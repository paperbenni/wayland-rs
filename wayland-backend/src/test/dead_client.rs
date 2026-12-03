use std::{ffi::CString, sync::Mutex};

use super::*;
use crate::protocol::Message;
use crate::sys::{client as client_sys, server as server_sys};

/// Server-side object data that tries to emit an event while the owning client
/// is being destroyed.
///
/// During `wl_client_destroy` resources are torn down while the client is
/// already detached. Sending an event from one of those destructors targets a
/// client that can no longer be looked up; the backend must report `InvalidId`
/// rather than panic.
#[derive(Default)]
struct DestructorEventData {
    globals: Mutex<Vec<server_sys::ObjectId>>,
    secondary: Mutex<Option<server_sys::ObjectId>>,
    attempts: Mutex<Vec<Result<(), crate::types::server::InvalidId>>>,
}

impl server_sys::ObjectData<()> for DestructorEventData {
    fn request(
        self: Arc<Self>,
        _handle: &server_sys::Handle,
        _data: &mut (),
        _client_id: server_sys::ClientId,
        msg: Message<server_sys::ObjectId, OwnedFd>,
    ) -> Option<Arc<dyn server_sys::ObjectData<()>>> {
        if msg.opcode == 1 {
            if let [Argument::NewId(secondary)] = &msg.args[..] {
                *self.secondary.lock().unwrap() = Some(secondary.clone());
                return Some(Arc::new(DoNothingData));
            }
        }
        None
    }

    fn destroyed(
        self: Arc<Self>,
        handle: &server_sys::Handle,
        _data: &mut (),
        _client_id: server_sys::ClientId,
        object_id: server_sys::ObjectId,
    ) {
        let peer = {
            let globals = self.globals.lock().unwrap();
            globals.iter().find(|id| **id != object_id).cloned()
        };
        let (Some(peer), Some(secondary)) = (peer, self.secondary.lock().unwrap().clone()) else {
            return;
        };

        // `ack_secondary` takes an object argument, which is the path that used
        // to unwrap the client lookup.
        let result = handle.send_event(message!(peer, 1, [Argument::Object(secondary)]));
        self.attempts.lock().unwrap().push(result);
    }
}

impl server_sys::GlobalHandler<()> for DestructorEventData {
    fn bind(
        self: Arc<Self>,
        _handle: &server_sys::Handle,
        _data: &mut (),
        _client_id: server_sys::ClientId,
        _global_id: server_sys::GlobalId,
        object_id: server_sys::ObjectId,
    ) -> Arc<dyn server_sys::ObjectData<()>> {
        self.globals.lock().unwrap().push(object_id);
        self
    }
}

/// Bind the global twice with a secondary created in between, then disconnect
/// the client. Whichever binding is destroyed first still has a live peer and
/// secondary object to use as the event target/argument.
#[test]
fn destructor_event_to_destroyed_client_does_not_panic() {
    let (tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut server = server_sys::Backend::<()>::new().unwrap();
    let _client_id = server.handle().insert_client(rx, Arc::new(())).unwrap();
    let client = client_sys::Backend::connect(tx).unwrap();

    let data = Arc::new(DestructorEventData::default());
    server.handle().create_global(&interfaces::TEST_GLOBAL_INTERFACE, 5, data.clone());

    let display = client.display_id();
    let registry = client
        .send_request(
            message!(display, 1, [Argument::NewId(client_sys::ObjectId::null())]),
            Some(Arc::new(DoNothingData)),
            Some((&interfaces::WL_REGISTRY_INTERFACE, 1)),
        )
        .unwrap();

    let bind = |id| {
        message!(
            registry.clone(),
            0,
            [
                Argument::Uint(1),
                Argument::Str(Some(Box::new(
                    CString::new(interfaces::TEST_GLOBAL_INTERFACE.name.as_bytes()).unwrap(),
                ))),
                Argument::Uint(5),
                Argument::NewId(id),
            ],
        )
    };

    let global_a = client
        .send_request(
            bind(client_sys::ObjectId::null()),
            Some(Arc::new(DoNothingData)),
            Some((&interfaces::TEST_GLOBAL_INTERFACE, 5)),
        )
        .unwrap();

    // Created between the two bindings so it outlives whichever binding is
    // destroyed first.
    let _secondary = client
        .send_request(
            message!(global_a, 1, [Argument::NewId(client_sys::ObjectId::null())]),
            Some(Arc::new(DoNothingData)),
            None,
        )
        .unwrap();

    let _global_b = client
        .send_request(
            bind(client_sys::ObjectId::null()),
            Some(Arc::new(DoNothingData)),
            Some((&interfaces::TEST_GLOBAL_INTERFACE, 5)),
        )
        .unwrap();

    client.flush().unwrap();
    server.dispatch_all_clients(&mut ()).unwrap();
    server.flush(None).unwrap();

    // Closing the socket makes libwayland destroy the client and invoke the
    // object destructors.
    drop(client);
    server.dispatch_all_clients(&mut ()).unwrap();
    server.flush(None).unwrap();

    let attempts = data.attempts.lock().unwrap();
    assert!(!attempts.is_empty(), "no destructor managed to attempt an event");
    assert!(
        attempts.iter().all(Result::is_err),
        "events to a destroyed client must fail, got {attempts:?}"
    );
}
