use crate::util::*;
use crossbeam_channel::{Receiver, TryRecvError, bounded};
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::thread::{JoinHandle, spawn};

/// Spawns a blocking function onto a separate thread, returning a future that resolves to its output.
/// 
/// The thread will be joined when the future is dropped, unless the thread handle has been taken with [`Blocking::take_thread_handle`] or forgotten with [`Blocking::forget_thread_handle`].
/// 
/// Panics will be propagated to the caller when the future is polled.
pub fn blocking<F, T>(func: F) -> Blocking<T>
where
	F: FnOnce() -> T + Send + 'static,
	T: Send + 'static,
{
	let (sender, receiver) = bounded(1);
	let waker = Arc::new(Mutex::new(None::<Waker>));
	let waker2 = waker.clone();
	let thread = spawn(move || {
		let _ = sender.try_send(catch_unwind(AssertUnwindSafe(func)));
		if let Some(waker) = waker2.lock().unwrap().take() {
			waker.wake();
		}
	});

	Blocking {
		thread: Some(thread),
		waker,
		receiver,
	}
}

/// A future that resolves to the output of a blocking function run on a separate thread.
#[derive(Debug)]
pub struct Blocking<T> {
	thread: Option<JoinHandle<()>>,
	waker: Arc<Mutex<Option<Waker>>>,
	receiver: Receiver<Result<T, Box<dyn Any + Send>>>,
}

impl<T> Blocking<T> {
	/// Takes the thread handle, returning it if it hasn't already been taken or forgotten.
	#[inline]
	pub fn take_thread_handle(&mut self) -> Option<JoinHandle<()>> {
		self.thread.take()
	}

	/// Forgets the thread handle, preventing the thread from being joined when the future is dropped.
	#[inline]
	pub fn forget_thread_handle(&mut self) {
		self.take_thread_handle();
	}
}

impl<T> Drop for Blocking<T> {
	fn drop(&mut self) {
		if let Some(thread) = self.thread.take() {
			let _ = thread.join();
		}
	}
}

impl<T> Future for Blocking<T> {
	type Output = T;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		match self.receiver.try_recv() {
			Ok(Ok(value)) => Poll::Ready(value),
			Ok(Err(err)) => resume_unwind(err),
			Err(TryRecvError::Disconnected) => Poll::Pending,
			Err(TryRecvError::Empty) => {
				let mut waker = self.waker.lock().unwrap();
				*waker = Some(cx.waker().clone());
				Poll::Pending
			}
		}
	}
}
