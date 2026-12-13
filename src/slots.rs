use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;

/// I/O threads free for the readers.
pub(crate) struct Slots {
    free: Receiver<()>,
    returned: Sender<()>,
}

impl Slots {
    /// Creates `total` slots, `free` of them free.
    pub fn new(total: usize, free: usize) -> Self {
        let (returned, receiver) = crossbeam_channel::bounded(total);
        for _ in 0..free {
            returned.send(()).expect("receiver held");
        }
        Slots { free: receiver, returned }
    }

    /// Takes a free slot, waiting if none.
    pub fn take(&self) {
        self.free.recv().expect("sender held");
    }

    /// Frees a slot.
    pub fn give(&self) {
        self.returned.send(()).expect("receiver held");
    }
}
