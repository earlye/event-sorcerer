# Build context is the repository root (see docker-compose.yml). Three targets:
#   builder  compiles the Linux `api` binary
#   node     a Debian node with sshd, iptables and libfaketime, which Jepsen controls over ssh
#   control  the Jepsen control container: OpenJDK, Leiningen, this project and the built binary
# The builder and the nodes use Debian bookworm, so the binary that the builder links against glibc runs on the nodes.

FROM rust:1-bookworm AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p api \
    && cp target/release/api /api

FROM debian:bookworm-slim AS node
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openssh-server iptables iproute2 iputils-ping procps psmisc curl ca-certificates \
        dpkg sudo faketime \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(ls /usr/lib/*-linux-gnu/faketime/libfaketime.so.1)" /usr/local/lib/libfaketime.so.1 \
    && (update-alternatives --set iptables /usr/sbin/iptables-legacy || true) \
    && (update-alternatives --set ip6tables /usr/sbin/ip6tables-legacy || true) \
    && mkdir -p /run/sshd /opt/es \
    && echo 'root:root' | chpasswd \
    && sed -i 's/^#\?PermitRootLogin.*/PermitRootLogin yes/' /etc/ssh/sshd_config \
    && sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication yes/' /etc/ssh/sshd_config
EXPOSE 22 9000
CMD ["/usr/sbin/sshd", "-D", "-e"]

# Trixie, not bookworm: the core.rrb-vector that jepsen pulls in needs java.util.SequencedCollection (Java 21).
FROM debian:trixie-slim AS control
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jdk-headless leiningen libjna-java git gnuplot-nox graphviz \
        openssh-client curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV LEIN_ROOT=1
WORKDIR /jepsen
COPY jepsen/project.clj /jepsen/project.clj
RUN lein deps
COPY jepsen/src /jepsen/src
COPY jepsen/resources /jepsen/resources
COPY --from=builder /api /opt/es-build/api
CMD ["sleep", "infinity"]
