use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct CountingAllocator {
    allocated: AtomicUsize,
    deallocated: AtomicUsize,
    peak_live: AtomicUsize,
}

impl CountingAllocator {
    pub const fn new() -> CountingAllocator {
        CountingAllocator {
            allocated: AtomicUsize::new(0),
            deallocated: AtomicUsize::new(0),
            peak_live: AtomicUsize::new(0),
        }
    }

    pub fn peak_live(&self) -> usize {
        self.peak_live.load(Ordering::SeqCst)
    }

    pub fn restart_peak(&self) {
        self.peak_live.store(self.live(), Ordering::SeqCst);
    }

    pub fn allocated(&self) -> usize {
        self.allocated.load(Ordering::SeqCst)
    }

    pub fn live(&self) -> usize {
        let deallocated = self.deallocated.load(Ordering::SeqCst);
        self.allocated() - deallocated
    }

    fn count_allocation(&self, ptr: *mut u8, size: usize) -> *mut u8 {
        if !ptr.is_null() {
            let allocated = self.allocated.fetch_add(size, Ordering::SeqCst) + size;
            let live = allocated.saturating_sub(self.deallocated.load(Ordering::SeqCst));
            self.peak_live.fetch_max(live, Ordering::SeqCst);
        }
        ptr
    }
}

impl Default for CountingAllocator {
    fn default() -> CountingAllocator {
        CountingAllocator::new()
    }
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.count_allocation(unsafe { System.alloc(layout) }, layout.size())
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        self.count_allocation(unsafe { System.alloc_zeroed(layout) }, layout.size())
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        self.deallocated.fetch_add(layout.size(), Ordering::SeqCst);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved =
            self.count_allocation(unsafe { System.realloc(ptr, layout, new_size) }, new_size);
        if !moved.is_null() {
            self.deallocated.fetch_add(layout.size(), Ordering::SeqCst);
        }
        moved
    }
}
