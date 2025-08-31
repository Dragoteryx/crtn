use crate::util::*;

#[cfg(feature = "std")]
mod blocking;
#[cfg(feature = "std")]
pub use blocking::*;

/// Returns a future that yields to the executor once when awaited.
#[inline]
pub const fn yield_now() -> YieldNow {
	YieldNow { done: false }
}

/// A future that yields to the executor once when awaited.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct YieldNow {
	done: bool,
}

impl Future for YieldNow {
	type Output = ();

	#[inline]
	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		match self.done {
			true => Poll::Ready(()),
			false => {
				self.done = true;
				cx.waker().wake_by_ref();
				Poll::Pending
			}
		}
	}
}
