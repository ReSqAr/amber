# Build context: the root of the repository (see docker-compose.yml).
FROM ubuntu:24.04 AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates curl build-essential clang libclang-dev cmake \
    && rm -rf /var/lib/apt/lists/*
RUN curl -sSf https://static.rust-lang.org/rustup/rustup-init.sh \
    | sh -s -- -y --profile minimal --default-toolchain stable
ENV PATH=/root/.cargo/bin:$PATH
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p amber-next \
    && cp target/release/amber-next /amber-next

FROM ubuntu:24.04
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       openssh-server openssh-client python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /run/sshd /root/.ssh \
    # A throwaway key shared by the two test containers. Never use this image
    # for anything but the test.
    && ssh-keygen -q -t ed25519 -N '' -f /root/.ssh/id_ed25519 \
    && cp /root/.ssh/id_ed25519.pub /root/.ssh/authorized_keys \
    && printf 'Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n  LogLevel ERROR\n' \
       > /root/.ssh/config \
    && printf 'MaxStartups 100\nMaxSessions 100\n' > /etc/ssh/sshd_config.d/soak.conf
COPY --from=build /amber-next /usr/local/bin/amber-next
COPY next/soak/soak.py /usr/local/bin/soak
RUN chmod +x /usr/local/bin/soak
