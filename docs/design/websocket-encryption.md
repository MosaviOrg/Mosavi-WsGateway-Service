# ws-gateway WebSocket link encryption design

> **Status: implemented.** This is the design as written before the implementation. What the code does today:
>
> - Configuration: `GW_ENCRYPTION_MODE` = `off` (default; also any unknown value) / `optional` / `required`, and `GW_BOT_PRIVATE_KEY`. An empty bot key forces `off`.
> - Handshake (`authorizeEncryption` in `internal/gateway/conn/core.go`): `off` ignores `X-Content-ek`. `optional`: no header → plaintext session; header that cannot be decrypted → rejected. `required`: missing or undecryptable header → rejected. A header without a `Pubkey` header is rejected in both modes. A rejected handshake gets HTTP 400 from the WebSocket library.
> - The gateway depends on Mosavi-Go-Common and uses its `transport` package: `DecryptSessionKey` (NIP-44 v2, the key must be 32 bytes), `DecryptFrame` / `EncryptFrame` (AES-256-CBC, IV = key[:16], PKCS7, raw binary), which wrap the `encrypt` functions named in §3.
> - Uplink: decrypted in `Core.OnMessage` before routing; a non-binary frame or a decryption failure on an encrypted session closes the connection (code 1000, no reason). The plaintext is forwarded upstream as a text frame.
> - Downlink: encrypted at the exit of the per-connection writer (`transport.Writer`), so every frame queued for the client is encrypted and sent as binary: relay and Switchboard downlink, business pushes, and the frames the gateway builds itself (`NOTICE`, `OK`, `EOSE`, `CLOSED`, `COUNT`). WebSocket control frames (ping, pong, close) are not encrypted. Frames the gateway sends **upstream** (the REQ replay, the aggregate `REQ`) are plaintext like all upstream traffic; §4.5 lists them by mistake.
> - The file and line references in §4 describe the code before it was split into packages; the code now lives in `internal/gateway/conn` (handshake, uplink) and Mosavi-Go-Common `transport` (writer, crypto).

## 1. Goals and boundaries

Link-level encryption for the WebSocket communication **client ↔ ws-gateway**; relay / Switchboard are **not changed**: after decrypting, the gateway still passes plaintext JSON through to the upstreams, and encrypts what it writes back to the client.

- What is encrypted: every WS message.
- Unchanged: the business protocol structure (Nostr `[...]`, business `{...}`), the prefix allow-list dispatch logic, the channel send-permission check, the aggregate subscription.
- Authentication: still done by Mosavi-Gateway-Service in front; ws-gateway reuses the `Pubkey` header passed through by it to obtain the user pubkey.

### Key background: reusing the existing HTTP API encryption convention

`X-Content-ek` + this hybrid scheme (NIP44-wrapped key + AES-256-CBC + IV = first 16 bytes of the key) is **not a new invention**; it is the same convention the existing HTTP API encryption already uses:

- Client: the clients' HTTP body encryption
- Server: the encryption middleware of the business services (for example `internal/server/http/middlewares/encrypt.go` in the Group and Channel services)
- Common library: `github.com/MosaviOrg/Mosavi-Go-Common/encrypt`

The WS scheme = moving it over to the WebSocket link (this is also why the first draft's AES-GCM was changed back to AES-CBC: to stay uniform with the existing API). The key encoding, the IV rule, the bot identity and the encryption / decryption functions are therefore all existing and already in use, and the implementation risk is low.

## 2. Protocol specification (as implemented by the clients)

### Handshake
- The client sends `X-Content-ek = NIP44v2(32-byte AES session key)` in the request headers of the WS upgrade.
  - Client side: encrypted with `user privkey + bot pubkey`.
  - Server side: decrypted with `bot privkey + user pubkey`.
- The key does not change within the same underlying connection; the client generates a new one on reconnect / when switching domains.
- **Header name case**: HTTP headers are case-insensitive. The constant of the existing HTTP services is the lower-case `x-content-ek`; gws `r.Header.Get("X-Content-ek")` is case-insensitive, so this is safe.

### Frames
- With encryption enabled, **binary frames** in both directions (`gws.OpcodeBinary`).
- Algorithm **AES-256-CBC**; IV = **first 16 bytes of the AES key** (fixed, same as the HTTP API).
- Frame = **pure ciphertext**: no IV prepended, no Base64, no HMAC, no integrity check.
- Plaintext = the UTF-8 JSON bytes of the original WS message.

### Key encoding (confirmed in the client code)
The 32-byte AES key goes into NIP44 encryption as **raw bytes**, **not hex / base64**.
- Client: `generateRandomKey()` → `Data` → `encryptWithBytes(plaintext: key)` (no encoding conversion).
- Server: the `[]byte` returned by `Nip44Decrypt` is **used directly as the AES key**, IV = `key[:16]`; **do not decode it again**.

## 3. Reuse boundary of go-common

When this was written ws-gateway did **not depend** on go-common and `require github.com/MosaviOrg/Mosavi-Go-Common` had to be added; it now depends on it, and the functions below are reached through its `transport` package.

| Purpose | Reused function | Remarks |
|---|---|---|
| Decrypt `X-Content-ek` in the handshake | `encrypt.Nip44Decrypt(ek, userPubkeyHex, botPrivKeyHex) ([]byte, error)` | Returns the raw 32-byte key |
| Frame decryption | `encrypt.AesDecryptWithIV(ciphertext, key, key[:16]) ([]byte, error)` | Pure `[]byte`, no base64 |
| Frame encryption | `encrypt.AesEncryptWithIV(plaintext, key, key[:16]) ([]byte, error)` | Pure `[]byte`, no base64 |

> ⚠️ **Do not use** `HybridEncryptAES / HybridDecryptAES / EncryptionByAes / DecryptionByAes` - they are tied to the base64 `Wire` JSON structure (designed for HTTP bodies). WS frames are raw binary, so the lower-level `AesEncryptWithIV/AesDecryptWithIV` must be used.

PKCS7 padding is handled inside `AesEncryptWithIV/AesDecryptWithIV` (consistent with `kCCOptionPKCS7Padding` on the client).

## 4. Server-side implementation (code change points)

The files are all in `internal/gateway/`; file names and line numbers refer to the code at the time of writing, before it was split into packages (see the status note at the top for where the code is now).

### 4.1 Extending the session state
New fields in `clientState` (`handler.go:27`):
```go
encEnabled bool   // whether this connection is in encrypted mode
aesKey     []byte // 32-byte session key (non-empty in encrypted mode)
```

### 4.2 Handshake: read the header + decrypt the key (`Authorize` callback, `handler.go:117-138`)
The existing `Authorize` already reads the whitelisted headers one by one and stores them in the session. Here:
1. Read `X-Content-ek` (`r.Header.Get`).
2. Take `Pubkey` (already visible in the same callback) as userPubkey.
3. Gate by the policy of the environment (see §5):
   - Missing + encryption required → **reject the handshake** (`Authorize` returns false / does not let it through).
   - Missing + plaintext allowed (`optional` mode) → plaintext session.
   - Present → `Nip44Decrypt` yields the aesKey; on failure → **reject the handshake**.
4. The resulting `encEnabled=true` / `aesKey` are passed through the session (a new key, e.g. `gw_enc`) to `OnOpen`, which loads them into `clientState` (following the pattern `gw_client_header` → `loadClientHeader`, `handler.go:127,163,405`).

> NIP44 decryption has the cost of an ECDH, so doing it in the handshake (once per connection) rather than per frame is correct.

### 4.3 Uplink decryption (`OnMessage` entry, `handler.go:236`)
Insert **after** `b := msg.Bytes()` (:242) and **before** `isNostrUpstreamFrame(b)` (:248):
```go
if st.encEnabled {
    if msg.Opcode != gws.OpcodeBinary { /* non-binary frame on an encrypted session → close the connection */ }
    plain, err := encrypt.AesDecryptWithIV(b, st.aesKey, st.aesKey[:16])
    if err != nil { /* decryption failed → close the connection, return no distinguishing error */ }
    b = plain // dispatch / send-permission check / forwarding below all work on the plaintext b
}
```
After that, `isNostrUpstreamFrame` / `checkChannelSend` / `st.relay.send` etc. are **all unchanged** (they operate on the plaintext `b`).
The processing order is fixed: **decrypt → dispatch → channel send-permission check → forward**.

> Note: `st.relay.send(msg.Opcode, b)` (:269) and the SB branch `sb.send(msg.Opcode, b)` (:285) send **plaintext** to the upstream, so the opcode must be changed to the type the upstream expects (the upstream uses plaintext text frames, so use `OpcodeText`; the `OpcodeBinary` of the client must not be carried over).

### 4.4 Downlink encryption (`onDown` callback, `handler.go:149-157`)
On the downlink path, `maybeRefreshOnMemberEvent` (:155) and `classifyDownstream` (:156) **both depend on plaintext JSON** (detecting channel member events / classification), so encryption must be inserted **after them and before `w.enqueue`**:
```go
onDown := func(opcode gws.Opcode, data []byte, src string) {
    h.maybeRefreshOnMemberEvent(st, src, data) // plaintext, keep
    cls := classifyDownstream(src, data)        // plaintext, keep
    out, oc := data, opcode
    if st.encEnabled {
        ct, err := encrypt.AesEncryptWithIV(data, st.aesKey, st.aesKey[:16])
        if err != nil { /* encryption failed → close the connection */ }
        out, oc = ct, gws.OpcodeBinary
    }
    w.enqueue(oc, out, cls, src)
}
```

### 4.5 Frames created by the gateway itself
Frames the gateway creates itself must also be encrypted + switched to binary on an encrypted session:
- OK frame of a send rejected by the channel send-permission check: `st.writer.enqueue(gws.OpcodeText, okFrame, ...)` (`handler.go:338`)
- NOTICE (`writer.go:108`), REQ replay (`reconnect.go:182`), the agg REQ sent on behalf of the client (`aggsub.go:152`)

It is recommended to funnel everything through one helper **before** `connWriter.enqueue` (e.g. `st.emitToClient(opcode, data, cls, src)`) that decides internally by `encEnabled` whether to encrypt + use binary, to avoid scattering this over many places. The downlink `onDown` and the self-created frames share the same funnel.

### 4.6 Upstream connections are not affected
The relay / SB upstream connections (`newReconnectingUpstream`, `handler.go:167,361`) **always send and receive plaintext** and need no change. Encryption exists only on the client ↔ gateway segment.

## 5. Configuration and environments

ws-gateway is configured entirely through environment variables (`config.go`).

### New configuration (`config.Env` + `NewEnv`, `config.go:13,64`)
| env | Meaning | Default |
|---|---|---|
| `GW_BOT_PRIVATE_KEY` | bot private key (hex), used to decrypt `X-Content-ek` with NIP44 | "" |
| `GW_ENCRYPTION_MODE` | `off` / `optional` / `required` | `off` |

- **bot private key**: the same bot identity as the relay / group bot is reused (the client uses the public key derived from it). It must be injected from a secret store and never be committed.
- **Choosing the mode**:
  - `optional`: without `X-Content-ek` plaintext is allowed; with it the session is encrypted (a header that cannot be decrypted is refused). Suited to a rollout period while some clients do not send the header.
  - `required`: a missing header or a failed decryption always refuses the connection.
  - `off`: no encryption (local use / rolling back).
- **Safe rollout**: when `GW_BOT_PRIVATE_KEY` is empty the mode is forced down to `off` (analogous to the channel send-permission check letting everything through when `sendPerm==nil`), so that a misconfiguration does not refuse all connections.

### Client version
The gateway never reads the client version (`Version/x` in the User-Agent) for encryption: the mode
(`off` / `optional` / `required`) is the only switch, and it applies to every client alike.

## 6. Error handling (padding oracle protection)

- A non-binary frame on an encrypted session → close the connection.
- AES-CBC decryption fails (padding / length not a multiple of 16) → close the connection and **return no distinguishing error such as padding or ciphertext length to the client** (the error of go-common `pkcs7UnPadding` is only logged, not returned).
- Decrypting `X-Content-ek` in the handshake fails → reject the handshake.
- Invalid JSON after decryption → handled like the same plaintext frame would be: routed by its prefix (no Nostr prefix → forwarded to Switchboard).
- `required` mode: missing `X-Content-ek` → connection refused; `optional` mode: missing → plaintext session.

## 7. Test points

Server side:
- NIP44 yields the AES key; an encrypted session decrypts client binary frames correctly; downlink is encrypted with the same key.
- `required` mode refuses a connection without `X-Content-ek`; `optional` mode allows plaintext when it is missing.
- A failed decryption closes the connection without leaking error details; a ciphertext length that is not a multiple of 16 triggers the failure.
- Encrypted Nostr / business messages enter the relay / SB flows correctly; the channel send-permission check works normally after decryption.
- Frames the gateway builds for the client (OK / NOTICE / EOSE / CLOSED / COUNT) are encrypted correctly on an encrypted session; frames it sends upstream (REQ replay, aggregate REQ) stay plaintext.
- Interoperability with the clients' encryption implementation: encrypt and decrypt in both directions with the same key pair and compare.

## 8. Suggested implementation order

1. Add the go-common dependency + write a thin wrapper inside ws-gateway (`crypto.go`: `DecryptFrame/EncryptFrame/DecryptSessionKey`).
2. Extend `clientState` + decrypt the key in `Authorize` + load it in `OnOpen`.
3. Decrypt at the `OnMessage` entry; change the upstream send to the plaintext opcode.
4. Downlink funnel helper + uniform encryption for `onDown` and the self-created frames.
5. Add the configuration + integration test in `optional` mode.
6. Cross-client verification + switch to `required`.

## 9. To be confirmed

- ⬜ The name `GW_ENCRYPTION_MODE` (a purely server-side decision). There is no UA version gating.
- ✅ Source of the bot private key (the existing bot identity; confirmed with the client side).
- ✅ Key encoding (raw bytes, confirmed in the client code).
