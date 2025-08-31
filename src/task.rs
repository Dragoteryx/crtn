use crate::util::*;
use core::cmp::Ordering as CmpOrdering;
use core::hash::{Hash, Hasher};
use core::sync::atomic::{AtomicBool, Ordering};

/// Creates a new task from the provided future.
pub fn task<F: IntoFuture>(future: F) -> Task<F::IntoFuture> {
	Task::new(future.into_future())
}

/// Blocks on the provided future.
pub fn block_on<F: IntoFuture>(future: F) -> F::Output {
	task(future).block()
}

pin_project! {
	/// A task that can be polled and blocked on.
	#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
	pub struct Task<F> {
		data: Arc<TaskData>,
		#[pin] future: F,
	}
}

impl<F: Future> Task<F> {
	/// Creates a new task from the provided future.
	pub fn new(future: F) -> Self {
		Self {
			future,
			data: Arc::new(TaskData {
				awake: AtomicBool::new(true),
			}),
		}
	}

	/// Returns whether the task is awake and ready to be polled.
	pub fn is_awake(&self) -> bool {
		self.data.awake.load(Ordering::Relaxed)
	}

	/// Polls the task.
	pub fn poll(self: Pin<&mut Self>) -> Poll<F::Output> {
		if !self.data.awake.swap(false, Ordering::Acquire) {
			Poll::Pending
		} else {
			let projection = self.project();
			let waker = Waker::from(projection.data.clone());
			let mut cx = Context::from_waker(&waker);
			projection.future.poll(&mut cx)
		}
	}

	/// Blocks on the task, polling it until completion.\
	/// This is implemented as a busy-wait loop and should be avoided if possible.
	pub fn block(self) -> F::Output {
		let mut task = pin!(self);
		loop {
			match task.as_mut().poll() {
				Poll::Ready(output) => break output,
				Poll::Pending => {
					#[cfg(feature = "std")]
					std::thread::yield_now();
				}
			}
		}
	}
}

impl<F: Future + Unpin> Task<F> {
	/// Polls the task.\
	/// This is only available for [`Unpin`](Unpin) futures.
	pub fn poll_unpin(&mut self) -> Poll<F::Output> {
		Pin::new(self).poll()
	}
}

impl<F: Future> IntoFuture for Task<F> {
	type Output = F::Output;
	type IntoFuture = F;

	fn into_future(self) -> F {
		self.future
	}
}

#[derive(Debug)]
struct TaskData {
	awake: AtomicBool,
}

impl Wake for TaskData {
	fn wake_by_ref(self: &Arc<Self>) {
		self.awake.store(true, Ordering::Release);
	}

	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
}

impl Eq for TaskData {}
impl PartialEq for TaskData {
	fn eq(&self, other: &Self) -> bool {
		self.awake.load(Ordering::Relaxed) == other.awake.load(Ordering::Relaxed)
	}
}

impl Ord for TaskData {
	fn cmp(&self, other: &Self) -> CmpOrdering {
		self.awake
			.load(Ordering::Relaxed)
			.cmp(&other.awake.load(Ordering::Relaxed))
	}
}

impl PartialOrd for TaskData {
	fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
		Some(self.cmp(other))
	}
}

impl Hash for TaskData {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.awake.load(Ordering::Relaxed).hash(state);
	}
}
