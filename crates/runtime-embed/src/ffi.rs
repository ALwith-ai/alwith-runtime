//! The same for an app that is not written in Rust; `include/alwith_runtime.h` declares it.

use std::ffi::{CStr, CString, c_char, c_void};
use std::path::Path;
use std::sync::Arc;

use crate::{Embedded, Lines};

type Receive = extern "C" fn(context: *mut c_void, line: *const c_char);
pub(crate) type EngineStart = extern "C" fn(receive: Receive, context: *mut c_void) -> *mut c_void;
pub(crate) type EngineSend = unsafe extern "C" fn(engine: *const c_void, line: *const c_char);

/// What the app or an engine passed for its own use; it answers for using it from another thread.
struct Context(*mut c_void);

// SAFETY: the pointer is only handed back to the function it came with.
unsafe impl Send for Context {}
// SAFETY: as above.
unsafe impl Sync for Context {}

fn lines(receive: Receive, context: *mut c_void) -> Lines {
    let context = Context(context);
    Arc::new(move |line: String| {
        let context = &context;
        let line = CString::new(line).expect("a line of JSON has no zero byte");
        receive(context.0, line.as_ptr());
    })
}

/// # Safety
///
/// `line` is text that ends in a zero byte.
unsafe fn text(line: *const c_char) -> String {
    // SAFETY: the caller keeps the contract above.
    unsafe { CStr::from_ptr(line) }.to_str().expect("a line is UTF-8").to_string()
}

/// Starts the Runtime; see the header.
///
/// # Safety
///
/// `storage` is text that ends in a zero byte.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn alwith_runtime_start(
    storage: *const c_char, receive: Receive, context: *mut c_void,
) -> *mut Embedded {
    // SAFETY: the caller keeps the contract above.
    let storage = unsafe { text(storage) };
    let told = lines(receive, context);
    match Embedded::start(Path::new(&storage), Arc::clone(&told)) {
        Ok(runtime) => Box::into_raw(Box::new(runtime)),
        Err(reason) => {
            told(serde_json::json!({ "type": "stopped", "reason": reason }).to_string());
            std::ptr::null_mut()
        }
    }
}

/// Gives the Runtime one line.
///
/// # Safety
///
/// `runtime` is what [`alwith_runtime_start`] returned, and `line` is text that ends in a zero byte.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn alwith_runtime_send(runtime: *const Embedded, line: *const c_char) {
    // SAFETY: the caller keeps the contract above.
    unsafe { (*runtime).send(text(line)) };
}

/// Hands the Runtime's lines for an engine to the engine's own function.
extern "C" fn heard(context: *mut c_void, line: *const c_char) {
    // SAFETY: `context` is the `Lines` leaked for this engine below, and the engine gives a line that ends in a
    // zero byte.
    let (said, line) = unsafe { (&*context.cast::<Lines>(), text(line)) };
    said(line);
}

/// Names an engine linked into the app; see the header.
///
/// # Safety
///
/// `runtime` is what [`alwith_runtime_start`] returned, `name` is text that ends in a zero byte, and `send`
/// takes what `start` returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn alwith_runtime_engine(
    runtime: *const Embedded, name: *const c_char, start: EngineStart, send: EngineSend,
) {
    // SAFETY: the caller keeps the contract above.
    let (runtime, name) = unsafe { (&*runtime, text(name)) };
    runtime.engine(
        &name,
        Box::new(move |said: Lines| {
            // The engine lives as long as the app, and so does what it is told to call.
            let engine = Context(start(heard, Box::into_raw(Box::new(said)).cast()));
            Arc::new(move |line: String| {
                let engine = &engine;
                let line = CString::new(line).expect("a line of JSON has no zero byte");
                // SAFETY: `engine.0` is what `start` returned, which `send` takes.
                unsafe { send(engine.0, line.as_ptr()) };
            })
        }),
    );
}
