// The Runtime inside an app. The app speaks the Runtime's own protocol to it, one JSON object a line each way,
// and holds every agent through it: the engine linked into the app, and the agents of other machines.

#ifndef ALWITH_RUNTIME_H
#define ALWITH_RUNTIME_H

/// Gets one line, on a thread of the sender's. The line is the receiver's only until the call returns.
typedef void (*alwith_receive)(void *context, const char *line);

/// Starts an engine linked into the app and names the function that gets each line it sends. An engine is
/// started once and lives as long as the app.
typedef void *(*alwith_engine_start)(alwith_receive receive, void *context);

/// Gives a started engine one line.
typedef void (*alwith_engine_send)(const void *engine, const char *line);

/// Starts the Runtime, which keeps what it records under the directory `storage`. `receive` gets each line it
/// sends. Null when the directory cannot be used; `receive` was then told why, as
/// `{"type":"stopped","reason":"..."}`.
void *alwith_runtime_start(const char *storage, alwith_receive receive, void *context);

/// Gives the Runtime one line.
void alwith_runtime_send(const void *runtime, const char *line);

/// Names an engine linked into the app. A `start` whose `launch` is `{"engine": "<name>"}` then holds it; a
/// `launch` with `remote` holds an agent on another machine, and needs no engine here.
void alwith_runtime_engine(const void *runtime, const char *name, alwith_engine_start start,
                           alwith_engine_send send);

#endif
