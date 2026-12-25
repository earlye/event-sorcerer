# HTMX renders server HTML, and web components fetch their own data

The admin UI keeps HTMX for navigation and for the content that the server renders. A web component ([ADR 0031](0031-ui-components-are-web-components.md)) that needs live data, or that renders data itself, fetches that data from a URL that the page gives it, and does not depend on HTMX. Later, a host application should be able to use these components in its own pages, outside the admin UI, but nothing supports that yet. Nothing that exists today is replaced.

For event and projection data, a component speaks the protocol of the instance's `/ws/v1` ([ADR 0012](0012-one-multiplexed-websocket-per-client.md)), through a proxy in the admin UI. The proxy needs its own path, such as `{prefix}/ws/instance`, because `{prefix}/ws/v1` is already the socket that sends HTML fragments to the admin UI's pages, and that socket stays. The proxy checks the `admin` role and, as that socket does, refuses a request whose `Origin` does not match, because a browser sends the admin UI's cookie with WebSocket requests from pages on other ports of the same host. The component takes the URL as an attribute, so a host application can point it at the host's own proxy, which makes its own `Origin` and permission checks.

Data that `/ws/v1` does not carry, such as a member's pending scrub, is fetched over HTTP from a URL given in the same way, through an admin UI route behind the same role check. The proxy, the route and the JavaScript client do not exist yet. Whoever builds the first component that needs one of them adds it, and decides whether components on a page share one socket.

## Considered options

- **Replace HTMX now.** No component needs that yet, and HTMX serves the server-rendered pages well enough.
- **Components connect to the instance directly.** A browser can open `/ws/v1`, but the instance's API has no authentication and does not check `Origin`, so every browser that can reach the instance could read and publish.
- **A second data API for events and projections in the admin UI**, such as JSON or server-sent events. It would be easier to read from JavaScript, but it would duplicate what `/ws/v1` does.

A proxy that forwards every document gives each `admin` user everything that the socket can do, including publishing. Whether it should forward only `subscribe` and `unsubscribe` is left to the change that builds it.
