use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;

/// I/O threads the readers may use at once, out of the ones the walk is not using.
pub(crate) struct Slots {
    free: Receiver<()>,
    returned: Sender<()>,
}

impl Slots {
    /// Creates slots for at most `total` threads, with `free` of them free.
    pub fn new(total: usize, free: usize) -> Self {
        let (returned, receiver) = crossbeam_channel::bounded(total);
        for _ in 0..free {
            returned.send(()).expect("receiver held");
        }
        Slots { free: receiver, returned }
    }

    /// Waits for a free slot and takes it.
    pub fn take(&self) {
        self.free.recv().expect("sender held");
    }

    /// Frees one slot.
    pub fn give(&self) {
        self.returned.send(()).expect("receiver held");
    }
}
