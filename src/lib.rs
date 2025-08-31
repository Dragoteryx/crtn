#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(nightly, feature(doc_auto_cfg))]
#![forbid(unsafe_code)]

extern crate alloc;

mod task;
pub use task::*;

/// Provides simple futures.
pub mod future;

/// A simple single threaded executor.
#[cfg(feature = "executor")]
pub mod executor;

/// Re-exports useful types, traits and macros for working with futures.
pub mod util {
	pub use alloc::sync::Arc;
	pub use alloc::task::Wake;
	pub use core::future::{Future, IntoFuture};
	pub use core::marker::{PhantomPinned, Unpin};
	pub use core::pin::{Pin, pin};
	pub use core::task::{Context, Poll, Waker};
	pub use pin_project_lite::pin_project;

	#[cfg(feature = "std")]
	pub use std::sync::Mutex;
}
