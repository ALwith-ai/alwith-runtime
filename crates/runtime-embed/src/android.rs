//! The same for an Android app: the functions of `ai.alwith.runtime.Runtime`. An app's code names no function of
//! a library, so an engine is named by the library it is in and the names of its two functions there.

use std::ffi::{CStr, CString, c_char, c_void};

use jni::objects::{GlobalRef, JClass, JObject, JString};
use jni::sys::jlong;
use jni::{JNIEnv, JavaVM};

use crate::Embedded;
use crate::ffi::{EngineSend, EngineStart, alwith_runtime_engine, alwith_runtime_send, alwith_runtime_start};

/// What takes the Runtime's lines: the app's object, and the machine its method is called in.
struct Receiver {
    machine: JavaVM,
    object: GlobalRef,
}

/// Gives a line of the Runtime to the app's `line(String)`, on the Runtime's thread.
extern "C" fn receive(context: *mut c_void, line: *const c_char) {
    // SAFETY: the context is the receiver `start` leaked, and the line ends in a zero byte.
    let (receiver, line) = unsafe { (&*context.cast::<Receiver>(), CStr::from_ptr(line)) };
    let mut env =
        receiver.machine.attach_current_thread_as_daemon().expect("the Runtime's thread joins the app's machine");
    let line = env.new_string(line.to_string_lossy()).expect("a line is a string");
    env.call_method(&receiver.object, "line", "(Ljava/lang/String;)V", &[(&line).into()])
        .expect("the app takes a line");
    env.delete_local_ref(line).expect("the line is let go");
}

fn text(env: &mut JNIEnv, string: &JString) -> CString {
    let string: String = env.get_string(string).expect("the app passes a string").into();
    CString::new(string).expect("the app's text has no zero byte")
}

/// Starts the Runtime, which keeps what it records under `storage` and gives each line it sends to
/// `receiver.line(String)`. 0 when the directory cannot be used; the receiver was then told why.
#[unsafe(no_mangle)]
pub extern "system" fn Java_ai_alwith_runtime_Runtime_start(
    mut env: JNIEnv, _class: JClass, storage: JString, receiver: JObject,
) -> jlong {
    let storage = text(&mut env, &storage);
    let receiver = Receiver {
        machine: env.get_java_vm().expect("the app runs in a machine"),
        object: env.new_global_ref(receiver).expect("the receiver is kept"),
    };
    // The Runtime lives as long as the app, and so does what takes its lines.
    let context = Box::into_raw(Box::new(receiver));
    // SAFETY: the text ends in a zero byte.
    unsafe { alwith_runtime_start(storage.as_ptr(), receive, context.cast()) as jlong }
}

/// Gives the Runtime one line from the app.
#[unsafe(no_mangle)]
pub extern "system" fn Java_ai_alwith_runtime_Runtime_send(
    mut env: JNIEnv, _class: JClass, runtime: jlong, line: JString,
) {
    let line = text(&mut env, &line);
    // SAFETY: the Runtime is what `start` returned.
    unsafe { alwith_runtime_send(runtime as *const Embedded, line.as_ptr()) }
}

/// Names an engine of a library the app has loaded: the functions `start` and `send` of `library`, which are
/// what `alwith_runtime_engine` takes. Throws `IllegalArgumentException` when the library has no such function.
#[unsafe(no_mangle)]
pub extern "system" fn Java_ai_alwith_runtime_Runtime_engine(
    mut env: JNIEnv, _class: JClass, runtime: jlong, name: JString, library: JString, start: JString, send: JString,
) {
    let (name, library) = (text(&mut env, &name), text(&mut env, &library));
    let (start, send) = (text(&mut env, &start), text(&mut env, &send));
    // SAFETY: the texts end in a zero byte; a library that is not loaded, or has no such function, gives null.
    let (started, sent) = unsafe {
        let library = libc::dlopen(library.as_ptr(), libc::RTLD_NOW);
        if library.is_null() {
            (std::ptr::null_mut(), std::ptr::null_mut())
        } else {
            (libc::dlsym(library, start.as_ptr()), libc::dlsym(library, send.as_ptr()))
        }
    };
    if started.is_null() || sent.is_null() {
        let missing = format!("{library:?} has no functions {start:?} and {send:?}");
        env.throw_new("java/lang/IllegalArgumentException", missing).expect("the app is told");
        return;
    }
    // SAFETY: the app names functions of the shape the header declares, and the Runtime is what `start` returned.
    unsafe {
        let start = std::mem::transmute::<*mut c_void, EngineStart>(started);
        let send = std::mem::transmute::<*mut c_void, EngineSend>(sent);
        alwith_runtime_engine(runtime as *const Embedded, name.as_ptr(), start, send);
    }
}
