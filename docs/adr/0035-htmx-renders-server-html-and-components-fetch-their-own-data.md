# HTMX renders server HTML, and web components fetch their own data

The admin UI keeps HTMX for navigation and for the content that the server renders. A web component ([ADR 0031](0031-ui-components-are-web-components.md)) that needs live data, or that renders data itself, fetches that data from a URL that the page gives it, and does not depend on HTMX. We plan for a host application to use these components in its own pages, outside the admin UI, although nothing provides that yet. Nothing that exists today is replaced.

For event and projection data, a component speaks the protocol of the instance's `/ws/v1` ([ADR 0012](0012-one-multiplexed-websocket-per-client.md)), through a proxy in the admin UI that checks the `admin` role. The component takes the URL as an attribute, such as `src="/admin/ws/v1"`, so a host application can put its own proxy and permission checks in the same place. Data that `/ws/v1` does not carry, such as an instance's pending scrub, is fetched over HTTP from a URL given in the same way. The proxy and the JavaScript client do not exist yet; the first component that needs them brings them.

## Considered options

- **Replace HTMX now.** There is no component yet that needs to, and HTMX serves the server-rendered pages.
- **Components connect to the instance directly.** A browser can open `/ws/v1`, but the instance's API has no authentication and does not check `Origin`, so every browser that can reach the instance could read and publish.
- **A second data API in the admin UI**, such as JSON or server-sent events. It would be easier to read from JavaScript, but it would duplicate what `/ws/v1` does.

A proxy that forwards every document gives each `admin` user everything that the socket can do, including publishing. Whether it should forward only `subscribe` and `unsubscribe` is left to the change that builds it.
