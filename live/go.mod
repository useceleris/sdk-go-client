// The acceptance suites, against a real Celeris stack. A module of their own,
// so the test-only signer they need is not part of the client module.
module github.com/useceleris/sdk-go-client/live

go 1.25.0

require github.com/useceleris/sdk-go-client/v2 v2.0.0

require github.com/coder/websocket v1.8.15 // indirect

replace github.com/useceleris/sdk-go-client/v2 => ../
