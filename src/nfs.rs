use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use anyhow::Context;
use anyhow::anyhow;
use anyhow::bail;
use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use nfs3_client::ConnectError;
use nfs3_client::MountClient;
use nfs3_client::MountError;
use nfs3_client::Nfs3Client;
use nfs3_client::Nfs3Connection;
use nfs3_client::Nfs3ConnectionBuilder;
use nfs3_client::PortmapperClient;
use nfs3_client::RpcError;
use nfs3_client::net::Connector;
use nfs3_client::smol::SmolIo;
use nfs3_types::mount;
use nfs3_types::mount::mountstat3;
use nfs3_types::nfs3;
use nfs3_types::nfs3::FSINFO3args;
use nfs3_types::nfs3::GETATTR3args;
use nfs3_types::nfs3::LOOKUP3args;
use nfs3_types::nfs3::Nfs3Option;
use nfs3_types::nfs3::Nfs3Result;
use nfs3_types::nfs3::READ3args;
use nfs3_types::nfs3::READDIRPLUS3args;
use nfs3_types::nfs3::READDIRPLUS3resok;
use nfs3_types::nfs3::cookieverf3;
use nfs3_types::nfs3::diropargs3;
use nfs3_types::nfs3::entryplus3;
use nfs3_types::nfs3::fattr3;
use nfs3_types::nfs3::filename3;
use nfs3_types::nfs3::ftype3;
use nfs3_types::nfs3::nfs_fh3;
use nfs3_types::portmap;
use nfs3_types::rpc::auth_unix;
use nfs3_types::rpc::opaque_auth;
use parking_lot::Mutex;
use smol::Async;
use smol::net::TcpStream;
use socket2::Domain;
use socket2::Protocol;
use socket2::Socket;
use socket2::Type;

use crate::Task;
use crate::Work;
use crate::tracking::Tracking;
use crate::walk::PATH_CAPACITY;
use crate::walk::Submission;
use crate::walk::Walk;
use crate::walk::WalkCoverage;
use crate::walk::Walker;

const SCHEME: &str = "nfs://";
const READDIR_DIRCOUNT: u32 = 64 * 1024;
const READDIR_MAXCOUNT: u32 = 512 * 1024;
const MAX_READ: u32 = 1024 * 1024;
const PRIVILEGED_PORTS: RangeInclusive<u16> = 300..=1023;
const MACHINE_NAME: &[u8] = b"walk-work";
const ROOT_ID: u32 = 0;

/// TCP connection to an NFS server.
type Io = SmolIo<TcpStream>;

impl<W: Work> Walker<'_, W> {
    /// Walks one root over NFS on the calling thread, from the folder of its `nfs://` URL, skips the files with a record of the same size, and submits the other files it takes while the limit allows; returns the records to keep, how many it removed and how many it submitted.
    pub(crate) fn walk_nfs_root(&self, root: usize, value: &W::Root, text: &str, tracking: Tracking<W>) -> Walk<W::Record> {
        // mount
        let mounted = NfsUrl::parse(text).and_then(|url| {
            let (export, handle) = self.nfs.get_or_mount(&url)?;
            Ok((url, export, handle))
        });
        let (url, export, handle) = match mounted {
            Ok(mounted) => mounted,
            Err(error) => {
                self.work.root_failed(value, error);
                return tracking.into_walk(0, WalkCoverage::Partial);
            }
        };

        // walk
        let prefix = format!("{url}/");
        let mut folders = vec![NfsFolder { handle, relative: String::new(), depth: 0 }];
        let mut queued = 0;
        let mut failed = false;
        let mut stopped = false;
        let mut task = Task {
            relative: String::with_capacity(PATH_CAPACITY),
            path: PathBuf::with_capacity(PATH_CAPACITY),
            size: 0,
            modified: SystemTime::UNIX_EPOCH,
            queues: Arc::clone(&self.queues),
            nfs: None,
        };
        'folders: while let Some(folder) = folders.pop() {
            let mut cookie = 0;
            let mut cookieverf = cookieverf3::default();
            loop {
                // list
                let page = match export.list(&folder.handle, cookie, cookieverf) {
                    Ok(page) => page,
                    Err(error) => {
                        failed = true;
                        self.work.root_failed(value, error.context(format!("listing {prefix}{}", folder.relative)));
                        break;
                    }
                };
                if page.reply.entries.is_empty() && !page.reply.eof {
                    failed = true;
                    self.work.root_failed(value, anyhow!("listing {prefix}{}: server returned an empty page before the end", folder.relative));
                    break;
                }
                for entry in page.reply.entries.0 {
                    // filter entries
                    let entryplus3 { name, cookie: next, name_attributes, name_handle, .. } = entry;
                    cookie = next;
                    let Ok(name) = std::str::from_utf8(name.as_ref()) else {
                        continue;
                    };
                    if name.starts_with('.') {
                        continue;
                    }
                    let depth = folder.depth + 1;

                    // read entry
                    let found = match (name_handle, name_attributes) {
                        (Nfs3Option::Some(handle), Nfs3Option::Some(attributes)) => Ok((handle, attributes)),
                        _ => export.lookup(&folder.handle, name),
                    };
                    let (handle, attributes) = match found {
                        Ok(found) => found,
                        Err(error) => {
                            failed = true;
                            self.work.root_failed(value, error.context(format!("reading {prefix}{}{name}", folder.relative)));
                            continue;
                        }
                    };

                    // folder
                    if attributes.type_ == ftype3::NF3DIR {
                        if self.filter.takes_folder(OsStr::new(name), depth) {
                            folders.push(NfsFolder { handle, relative: format!("{}{name}/", folder.relative), depth });
                        }
                        continue;
                    }

                    // file
                    if attributes.type_ != ftype3::NF3REG || !self.filter.takes_file(name, depth) {
                        continue;
                    }
                    task.relative.clear();
                    task.relative.push_str(&folder.relative);
                    task.relative.push_str(name);
                    task.path.as_mut_os_string().clear();
                    task.path.as_mut_os_string().push(&prefix);
                    task.path.as_mut_os_string().push(&task.relative);
                    task.size = attributes.size;
                    task.modified = SystemTime::UNIX_EPOCH + Duration::new(u64::from(attributes.mtime.seconds), attributes.mtime.nseconds);
                    task.nfs = Some(NfsFile { export: Arc::clone(&export), handle });

                    // submit
                    match self.submit(root, &task, &tracking) {
                        Submission::Skipped => {}
                        Submission::Queued => queued += 1,
                        Submission::Stopped => {
                            stopped = true;
                            break 'folders;
                        }
                    }
                }
                if page.reply.eof {
                    break;
                }
                cookieverf = page.cookieverf;
            }
        }

        // report
        tracking.into_walk(queued, WalkCoverage::from_walk(failed, stopped))
    }
}

/// Folder waiting to be listed by an NFS walk: its handle, its path relative to the root with a trailing `/`, and its depth, the root being at 0.
struct NfsFolder {
    handle: nfs_fh3,
    relative: String,
    depth: usize,
}

/// Folder on an NFS server, from an `nfs://<host>[:<port>]/<path>` URL; the port is the NFS port, found by the portmapper without it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NfsUrl {
    host: String,
    port: Option<u16>,
    /// Path on the server, without leading or trailing `/`.
    path: String,
}

impl NfsUrl {
    /// Tells whether a root folder is an `nfs://` URL, with `/` or `\` separators, case ignored.
    pub fn is_url(text: &str) -> bool {
        let bytes = text.as_bytes();
        bytes.len() >= SCHEME.len() && bytes[..4].eq_ignore_ascii_case(b"nfs:") && bytes[4..SCHEME.len()].iter().all(|byte| matches!(byte, b'/' | b'\\'))
    }

    /// Parses an `nfs://<host>[:<port>]/<path>` URL, with `/` or `\` separators, repeated and trailing ones ignored.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        if !Self::is_url(text) {
            bail!("{text} is not an nfs:// URL");
        }
        let normalized = text[SCHEME.len()..].replace('\\', "/");
        let (authority, path) = normalized.split_once('/').unwrap_or((&normalized, ""));
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port)) => (host, Some(port.parse::<u16>().with_context(|| format!("{text} has an invalid port"))?)),
            None => (authority, None),
        };
        if host.is_empty() {
            bail!("{text} has no server");
        }
        let path = path.split('/').filter(|component| !component.is_empty()).collect::<Vec<_>>().join("/");
        Ok(NfsUrl { host: host.to_owned(), port, path })
    }

    /// Path to mount on the server, from `/`.
    fn mount_path(&self) -> String {
        format!("/{}", self.path)
    }

    /// Components of the path below a folder of the server, `None` when the path is not inside it.
    fn components_below<'url>(&'url self, folder: &str) -> Option<impl Iterator<Item = &'url str>> {
        let mut components = self.path.split('/').filter(|component| !component.is_empty());
        for expected in folder.split('/').filter(|component| !component.is_empty()) {
            if components.next() != Some(expected) {
                return None;
            }
        }
        Some(components)
    }
}

impl fmt::Display for NfsUrl {
    /// Writes the URL as `nfs://<host>[:<port>][/<path>]`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{SCHEME}{}", self.host)?;
        if let Some(port) = self.port {
            write!(formatter, ":{port}")?;
        }
        if !self.path.is_empty() {
            write!(formatter, "/{}", self.path)?;
        }
        Ok(())
    }
}

/// NFS servers and exports a run mounted, shared by the walk threads, so each export is mounted once.
#[derive(Default)]
pub(crate) struct NfsMounts {
    // a walk thread holds it while it mounts a missing export, so another root on the same export waits and finds it mounted; no lock-free map finds or inserts that way
    mounted: Mutex<Mounted>,
}

/// Servers connected and exports mounted so far.
#[derive(Default)]
struct Mounted {
    servers: Vec<Arc<NfsServer>>,
    exports: Vec<Arc<NfsExport>>,
}

impl NfsMounts {
    /// Gets the export that holds the folder of a URL, mounting it on first use, and the handle of the folder.
    pub fn get_or_mount(&self, url: &NfsUrl) -> anyhow::Result<(Arc<NfsExport>, nfs_fh3)> {
        // export
        let mut mounted = self.mounted.lock();
        let found = mounted.exports.iter().filter(|export| export.server.serves(url) && url.components_below(&export.path).is_some()).max_by_key(|export| export.path.len()).map(Arc::clone);
        let export = match found {
            Some(export) => export,
            None => {
                // server
                let found = mounted.servers.iter().find(|server| server.serves(url)).map(Arc::clone);
                let server = match found {
                    Some(server) => server,
                    None => {
                        let server = Arc::new(NfsServer::connect(url)?);
                        mounted.servers.push(Arc::clone(&server));
                        server
                    }
                };

                // mount
                let export = Arc::new(server.mount(url)?);
                mounted.exports.push(Arc::clone(&export));
                export
            }
        };
        drop(mounted);

        // folder
        let handle = export.lookup_folder(url)?;
        Ok((export, handle))
    }
}

/// NFS server of a run: its address, ports and the source port it accepts, the credential of the calls, and its idle connections, shared by every export mounted from it.
pub(crate) struct NfsServer {
    host: String,
    port: Option<u16>,
    address: IpAddr,
    mount_port: u16,
    nfs_port: u16,
    source_port: SourcePort,
    credential: opaque_auth<'static>,
    idle: Receiver<Nfs3Client<Io>>,
    returned: Sender<Nfs3Client<Io>>,
}

impl NfsServer {
    /// Connects to the server of a URL: finds its mount and NFS ports with the portmapper, and opens the first NFS connection from a privileged port, or from any port when the system refuses privileged ones.
    fn connect(url: &NfsUrl) -> anyhow::Result<Self> {
        // address
        let address = (url.host.as_str(), 0).to_socket_addrs().with_context(|| format!("resolving {}", url.host))?.next().with_context(|| format!("{} has no address", url.host))?.ip();
        let credential = opaque_auth::auth_unix(&auth_unix::new(0, MACHINE_NAME, ROOT_ID, ROOT_ID, Vec::new())?)?;

        smol::block_on(async {
            // ports
            let mut portmapper =
                PortmapperClient::new(NodelayConnector.connect(SocketAddr::new(address, portmap::PMAP_PORT)).await.with_context(|| format!("connecting to the portmapper of {}", url.host))?);
            let mount_port = portmapper.getport(mount::PROGRAM, mount::VERSION, portmap::IPPROTO_TCP).await.with_context(|| format!("finding the mount port of {}", url.host))?;
            let nfs_port = match url.port {
                Some(port) => port,
                None => portmapper.getport(nfs3::PROGRAM, nfs3::VERSION, portmap::IPPROTO_TCP).await.with_context(|| format!("finding the NFS port of {}", url.host))?,
            };

            // source port
            let nfs_address = SocketAddr::new(address, nfs_port);
            let (source_port, io) = match SourcePort::Privileged.connect(nfs_address).await {
                Err(error) if error.kind() == io::ErrorKind::PermissionDenied => (SourcePort::Any, SourcePort::Any.connect(nfs_address).await),
                connected => (SourcePort::Privileged, connected),
            };
            let io = io.with_context(|| format!("connecting to {nfs_address}"))?;

            // pool
            let (returned, idle) = crossbeam_channel::unbounded();
            returned.send(Nfs3Client::new_with_auth(io, credential.clone(), opaque_auth::default())).expect("receiver held");
            Ok(NfsServer { host: url.host.clone(), port: url.port, address, mount_port, nfs_port, source_port, credential, idle, returned })
        })
    }

    /// Tells whether the folder of a URL is on this server.
    fn serves(&self, url: &NfsUrl) -> bool {
        self.host.eq_ignore_ascii_case(&url.host) && self.port == url.port
    }

    /// Mounts the folder of a URL, or the longest export that holds it when the server refuses to mount the folder itself, and reads the largest read the export takes.
    fn mount(self: &Arc<Self>, url: &NfsUrl) -> anyhow::Result<NfsExport> {
        // mount
        let folder = url.mount_path();
        let (path, connection) = match smol::block_on(self.connect_mount(&folder)) {
            Ok(connection) => (folder, connection),
            Err(ConnectError::Mount(MountError::Denied(mountstat3::MNT3ERR_ACCES | mountstat3::MNT3ERR_NOENT))) => {
                let export =
                    self.exports()?.into_iter().filter(|export| url.components_below(export).is_some()).max_by_key(String::len).with_context(|| format!("no export of {} holds {url}", self.host))?;
                let connection = smol::block_on(self.connect_mount(&export)).with_context(|| format!("mounting {export} on {}", self.host))?;
                (export, connection)
            }
            Err(error) => return Err(anyhow::Error::new(error).context(format!("mounting {url}"))),
        };
        let root = connection.root_nfs_fh3();
        self.returned.send(connection.into_nfs3_client()).expect("receiver held");

        // limits
        let read_size = match self.call(async |client| client.fsinfo(&FSINFO3args { fsroot: root.clone() }).await)? {
            Nfs3Result::Ok(info) if info.rtmax == 0 => MAX_READ,
            Nfs3Result::Ok(info) => info.rtmax.min(MAX_READ),
            Nfs3Result::Err((status, _)) => bail!("reading the limits of {path} on {}: {status}", self.host),
        };
        Ok(NfsExport { server: Arc::clone(self), path, root, read_size })
    }

    /// Mounts a path of the server with the ports and source port found when connecting.
    async fn connect_mount(&self, path: &str) -> Result<Nfs3Connection<Io>, ConnectError> {
        Nfs3ConnectionBuilder::new(NodelayConnector, self.address.to_string(), path)
            .mount_port(self.mount_port)
            .nfs3_port(self.nfs_port)
            .connect_from_privileged_port(self.source_port == SourcePort::Privileged)
            .credential(self.credential.clone())
            .mount()
            .await
    }

    /// Paths the server exports.
    fn exports(&self) -> anyhow::Result<Vec<String>> {
        smol::block_on(async {
            let io = self.source_port.connect(SocketAddr::new(self.address, self.mount_port)).await?;
            let exports = MountClient::new_with_auth(io, self.credential.clone(), opaque_auth::default()).export().await.with_context(|| format!("listing the exports of {}", self.host))?;
            Ok(exports.into_inner().into_iter().map(|export| String::from_utf8_lossy(export.ex_dir.0.as_ref()).into_owned()).collect())
        })
    }

    /// Makes a call on an idle connection, or on a new one when none is idle, and keeps the connection for the next call unless the call broke it.
    fn call<T>(&self, call: impl AsyncFnOnce(&mut Nfs3Client<Io>) -> Result<T, RpcError>) -> anyhow::Result<T> {
        smol::block_on(async {
            // borrow
            let mut client = match self.idle.try_recv() {
                Ok(client) => client,
                Err(_) => {
                    let io = self.source_port.connect(SocketAddr::new(self.address, self.nfs_port)).await.with_context(|| format!("connecting to {}", self.host))?;
                    Nfs3Client::new_with_auth(io, self.credential.clone(), opaque_auth::default())
                }
            };

            // call
            let result = call(&mut client).await;

            // give back
            if result.as_ref().map_or_else(RpcError::is_connection_reusable, |_| true) {
                self.returned.send(client).expect("receiver held");
            }
            Ok(result?)
        })
    }
}

/// Local port the connections to a server come from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SourcePort {
    /// A port below 1024, which servers that only trust root clients require.
    Privileged,
    /// Any port the system picks, when it refuses to bind privileged ports.
    Any,
}

impl SourcePort {
    /// Opens a TCP connection to an address from this kind of port, skipping the privileged ports in use.
    async fn connect(self, address: SocketAddr) -> io::Result<Io> {
        match self {
            SourcePort::Any => NodelayConnector.connect(address).await,
            SourcePort::Privileged => {
                for port in PRIVILEGED_PORTS.rev() {
                    match NodelayConnector.connect_with_port(address, port).await {
                        Err(error) if matches!(error.kind(), io::ErrorKind::AddrInUse | io::ErrorKind::AddrNotAvailable) => continue,
                        connected => return connected,
                    }
                }
                Err(io::Error::new(io::ErrorKind::AddrInUse, "every privileged port is in use"))
            }
        }
    }
}

/// Opens TCP connections with `TCP_NODELAY` set, so each call is sent at once.
struct NodelayConnector;

impl Connector for NodelayConnector {
    type Connection = Io;

    /// Connects to an address from a port the system picks.
    async fn connect(&self, address: SocketAddr) -> io::Result<Io> {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        Ok(SmolIo::new(stream))
    }

    /// Connects to an address from a local port, failing with `AddrInUse` when the port is taken.
    async fn connect_with_port(&self, address: SocketAddr, local_port: u16) -> io::Result<Io> {
        // bind
        let unspecified: IpAddr = if address.is_ipv4() { Ipv4Addr::UNSPECIFIED.into() } else { Ipv6Addr::UNSPECIFIED.into() };
        let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
        socket.set_tcp_nodelay(true)?;
        socket.bind(&SocketAddr::new(unspecified, local_port).into())?;

        // connect
        let socket = smol::unblock(move || socket.connect(&address.into()).map(|()| socket)).await?;
        let stream = Async::new(std::net::TcpStream::from(socket))?;
        Ok(SmolIo::new(TcpStream::from(stream)))
    }
}

/// Export mounted from an NFS server: its path on the server, the handle of its root folder, and the largest read it takes.
pub(crate) struct NfsExport {
    server: Arc<NfsServer>,
    path: String,
    root: nfs_fh3,
    read_size: u32,
}

impl NfsExport {
    /// Looks up the folder of a URL inside the export, one component at a time from its root.
    fn lookup_folder(&self, url: &NfsUrl) -> anyhow::Result<nfs_fh3> {
        let mut handle = self.root.clone();
        for name in url.components_below(&self.path).with_context(|| format!("{url} is not inside {}", self.path))? {
            handle = self.lookup(&handle, name).with_context(|| format!("looking up {url}"))?.0;
        }
        Ok(handle)
    }

    /// Lists a page of a folder from a cookie, with the handle and attributes of each entry when the server gives them.
    fn list(&self, folder: &nfs_fh3, cookie: u64, cookieverf: cookieverf3) -> anyhow::Result<READDIRPLUS3resok<'static>> {
        let args = READDIRPLUS3args { dir: folder.clone(), cookie, cookieverf, dircount: READDIR_DIRCOUNT, maxcount: READDIR_MAXCOUNT };
        match self.server.call(async |client| client.readdirplus(&args).await)? {
            Nfs3Result::Ok(page) => Ok(page),
            Nfs3Result::Err((status, _)) => bail!("{status}"),
        }
    }

    /// Looks up an entry of a folder by name, with its attributes, asked separately when the lookup does not give them.
    fn lookup(&self, folder: &nfs_fh3, name: &str) -> anyhow::Result<(nfs_fh3, fattr3)> {
        // lookup
        let args = LOOKUP3args { what: diropargs3 { dir: folder.clone(), name: filename3::from(name.as_bytes()) } };
        let found = match self.server.call(async |client| client.lookup(&args).await)? {
            Nfs3Result::Ok(found) => found,
            Nfs3Result::Err((status, _)) => bail!("looking up {name}: {status}"),
        };

        // attributes
        let attributes = match found.obj_attributes {
            Nfs3Option::Some(attributes) => attributes,
            Nfs3Option::None => {
                let args = GETATTR3args { object: found.object.clone() };
                match self.server.call(async |client| client.getattr(&args).await)? {
                    Nfs3Result::Ok(read) => read.obj_attributes,
                    Nfs3Result::Err((status, _)) => bail!("reading the attributes of {name}: {status}"),
                }
            }
        };
        Ok((found.object, attributes))
    }
}

/// File found by an NFS walk: the export it is in and its handle, to read it without looking it up again.
#[derive(Clone)]
pub(crate) struct NfsFile {
    export: Arc<NfsExport>,
    handle: nfs_fh3,
}

impl NfsFile {
    /// Reads `len` bytes of the file from `offset`, fewer when it ends before, in reads of the largest size the export takes on one connection; `size` is the size the walk found, to reserve the bytes.
    pub fn read(&self, offset: u64, len: usize, size: u64) -> anyhow::Result<Vec<u8>> {
        self.export.server.call(async |client| {
            let mut bytes = Vec::with_capacity(len.min(usize::try_from(size.saturating_sub(offset)).unwrap_or(usize::MAX)));
            while bytes.len() < len {
                let position = offset + bytes.len() as u64;
                let args = READ3args { file: self.handle.clone(), offset: position, count: self.export.read_size.min(u32::try_from(len - bytes.len()).unwrap_or(u32::MAX)) };
                let read = match client.read(&args).await? {
                    Nfs3Result::Ok(read) => read,
                    Nfs3Result::Err((status, _)) => return Ok(Err(anyhow!("reading at {position}: {status}"))),
                };
                bytes.extend_from_slice(read.data.as_ref());
                if read.eof {
                    break;
                }
                if read.data.is_empty() {
                    return Ok(Err(anyhow!("reading at {position}: server returned no data before the end")));
                }
            }
            Ok(Ok(bytes))
        })?
    }
}

#[cfg(test)]
mod tests {
    use super::NfsUrl;

    #[test]
    fn parses_url_with_port_and_backslashes() {
        let url = NfsUrl::parse(r"NFS:\\nas:2049\volume1\games\\").unwrap();
        assert_eq!(url, NfsUrl { host: "nas".to_owned(), port: Some(2049), path: "volume1/games".to_owned() });
        assert_eq!(url.to_string(), "nfs://nas:2049/volume1/games");
    }

    #[test]
    fn parses_url_without_path() {
        let url = NfsUrl::parse("nfs://192.168.0.3/").unwrap();
        assert_eq!(url.mount_path(), "/");
        assert_eq!(url.to_string(), "nfs://192.168.0.3");
    }

    #[test]
    fn rejects_url_without_server_or_with_bad_port() {
        assert!(NfsUrl::parse("nfs:///volume1").is_err());
        assert!(NfsUrl::parse("nfs://nas:port/volume1").is_err());
        assert!(!NfsUrl::is_url("Z:/volume1"));
    }

    #[test]
    fn finds_components_below_export() {
        let url = NfsUrl::parse("nfs://nas/volume1/games/roms").unwrap();
        assert_eq!(url.components_below("/volume1").map(Iterator::collect::<Vec<_>>), Some(vec!["games", "roms"]));
        assert_eq!(url.components_below("/volume1/games/roms").map(Iterator::collect::<Vec<_>>), Some(vec![]));
        assert!(url.components_below("/volume1/gam").is_none());
    }
}
