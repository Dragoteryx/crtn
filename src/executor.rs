use crate::{task, util::*};
use crossbeam_channel::{Receiver, Sender, TryRecvError, bounded, unbounded};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug};
use std::sync::Mutex;

/// Returns how many tasks are in the thread local executor.
pub fn count_tasks() -> usize {
	Executor::thread_local(|executor| executor.count_tasks())
}

/// Drops all tasks in the thread local executor, returning how many were dropped.
pub fn drop_tasks() -> usize {
	Executor::thread_local(|executor| executor.drop_tasks())
}

/// Spawns a future onto the thread local executor, and returns a handle to its output.
pub fn spawn<F: IntoFuture + 'static>(future: F) -> JoinHandle<F::Output> {
	Executor::thread_local(|executor| executor.spawn(future))
}

/// Polls all pollable tasks in the thread local executor, returning how many were polled.\
/// This should be called periodically to ensure that tasks are polled, and will never poll the same task more than once per call.
pub fn poll() -> usize {
	Executor::thread_local(|executor| executor.poll())
}

/// Blocks until all tasks in the thread local executor are complete.\
/// This is implemented as a busy-wait loop and should be avoided if possible.
pub fn block() {
	Executor::thread_local(|executor| executor.block())
}

/// Blocks on the provided future while polling tasks in the thread local executor.\
/// This is implemented as a busy-wait loop and should be avoided if possible.
pub fn block_on<F: IntoFuture>(future: F) -> F::Output {
	Executor::thread_local(|executor| executor.block_on(future))
}

type Task<'f> = Pin<Box<dyn Future<Output = ()> + 'f>>;

/// A simple executor that runs futures on the current thread.
pub struct Executor<'f> {
	tasks: RefCell<HashMap<usize, Task<'f>>>,
	receiver: Receiver<usize>,
	sender: Sender<usize>,
	next_id: Cell<usize>,
}

impl Default for Executor<'_> {
	fn default() -> Self {
		Self::new()
	}
}

impl Debug for Executor<'_> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Executor")
			.field("tasks", &self.count_tasks())
			.finish()
	}
}

impl Executor<'static> {
	/// Fetches the thread local executor, creating it if it doesn't exist.
	pub fn thread_local<T>(func: impl FnOnce(&Self) -> T) -> T {
		thread_local! {
			static EXECUTOR: Executor<'static> = Executor::new();
		}

		EXECUTOR.with(func)
	}
}

impl<'f> Executor<'f> {
	/// Creates a new executor.
	pub fn new() -> Self {
		let (sender, receiver) = unbounded();
		Self {
			tasks: RefCell::default(),
			next_id: Cell::new(0),
			receiver,
			sender,
		}
	}

	/// Returns how many tasks are in the executor.
	pub fn count_tasks(&self) -> usize {
		self.tasks.borrow().len()
	}

	/// Drops all tasks in the executor, returning how many were dropped.
	pub fn drop_tasks(&self) -> usize {
		let mut tasks = self.tasks.borrow_mut();
		let len = tasks.len();
		tasks.clear();
		len
	}

	/// Spawns a future onto the executor, and returns a handle to its output.
	pub fn spawn<F: IntoFuture + 'f>(&self, future: F) -> JoinHandle<F::Output> {
		let (sender, receiver) = bounded(1);
		let waker = Arc::new(Mutex::new(None));
		let waker2 = waker.clone();
		let join_handle = JoinHandle { receiver, waker };

		self.poll_task(self.add_task(async move {
			let _ = sender.try_send(future.await);
			if let Some(waker) = waker2.lock().unwrap().take() {
				waker.wake();
			}
		}));

		join_handle
	}

	/// Polls all pollable tasks in the executor, returning how many were polled.\
	/// This should be called periodically to ensure that tasks are polled, and will never poll the same task more than once per call.
	pub fn poll(&self) -> usize {
		let pollable_tasks = self.receiver.try_iter().collect::<HashSet<_>>();
		let task_count = pollable_tasks.len();
		pollable_tasks.into_iter().for_each(|id| self.poll_task(id));
		task_count
	}

	/// Blocks until all tasks in the executor are complete.\
	/// This is implemented as a busy-wait loop and should be avoided if possible.
	pub fn block(&self) {
		while self.count_tasks() > 0 {
			self.poll();
		}
	}

	/// Blocks on the provided future while polling tasks in the executor.\
	/// This is implemented as a busy-wait loop and should be avoided if possible.
	pub fn block_on<F: IntoFuture>(&self, future: F) -> F::Output {
		let mut task = pin!(task(future));
		loop {
			self.poll();
			if let Poll::Ready(output) = task.as_mut().poll() {
				break output;
			}
		}
	}

	/// Adds a task to the executor.
	fn add_task<F: Future<Output = ()> + 'f>(&self, future: F) -> usize {
		let id = self.next_id.get();
		self.next_id.set(id.wrapping_add(1));
		self.tasks.borrow_mut().insert(id, Box::pin(future));
		id
	}

	/// Polls a task in the executor.
	fn poll_task(&self, id: usize) {
		struct TaskWake {
			sender: Sender<usize>,
			id: usize,
		}

		impl Wake for TaskWake {
			fn wake_by_ref(self: &Arc<Self>) {
				let _ = self.sender.send(self.id);
			}

			fn wake(self: Arc<Self>) {
				self.wake_by_ref();
			}
		}

		let task = self.tasks.borrow_mut().remove(&id);
		if let Some(mut task) = task {
			let waker = Waker::from(Arc::new(TaskWake {
				sender: self.sender.clone(),
				id,
			}));

			let mut context = Context::from_waker(&waker);
			if task.as_mut().poll(&mut context).is_pending() {
				self.tasks.borrow_mut().insert(id, task);
			}
		}
	}
}

/// A handle to the output of a spawned future.
#[derive(Debug)]
pub struct JoinHandle<T> {
	waker: Arc<Mutex<Option<Waker>>>,
	receiver: Receiver<T>,
}

impl<T> Future for JoinHandle<T> {
	type Output = T;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		match self.receiver.try_recv() {
			Ok(value) => Poll::Ready(value),
			Err(TryRecvError::Disconnected) => Poll::Pending,
			Err(TryRecvError::Empty) => {
				let waker = cx.waker().clone();
				*self.waker.lock().unwrap() = Some(waker);
				Poll::Pending
			}
		}
	}
}
