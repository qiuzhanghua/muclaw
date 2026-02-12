# muclaw

Go implementation of OpenClaw - a personal AI assistant.

This is a work-in-progress clone of [openclaw/openclaw](https://github.com/openclaw/openclaw) written in Go.

## Project Structure

- `cmd/openclaw` - CLI entry point
- `internal/gateway` - WebSocket control plane
- `internal/channels` - Messaging channels (terminal, websocket, etc.)
- `internal/agent` - AI agent logic
- `internal/tools` - Tools (browser, canvas, etc.)
- `pkg/utils` - Shared utilities

## Current Status

Basic echo agent with terminal channel and WebSocket gateway.

## Getting Started

Build:

```bash
go build -o muclaw ./cmd/openclaw
```

Run:

```bash
./muclaw --port 18789
```

Connect via WebSocket:

```javascript
// Example client
const ws = new WebSocket('ws://localhost:18789/ws');
```

Terminal input will be echoed back.

## Roadmap

1. Add real AI integration (OpenAI, Claude)
2. Implement more channels (WebChat, Discord, Slack)
3. Add tool system
4. Implement session management
5. Add configuration file support

## License

MIT