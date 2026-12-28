# End-to-end tests of dalgo

End-to-end tests are using [Firebase Local Emulator Suite](https://firebase.google.com/docs/emulator-suite).

## Source code

End-to-end tests are initialized at [e2e_test.go](e2e_test.go).

Install the Firebase CLI and a Java runtime supported by its Firestore emulator.
The tests start their own emulator with a disposable demo project and allocate
loopback ports for Firestore, its WebSocket, the emulator hub, and logging. Each
test stops its own emulator during cleanup.

