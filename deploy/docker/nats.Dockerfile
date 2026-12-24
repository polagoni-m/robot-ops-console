# NATS with a data directory owned by an unprivileged user (the base image runs as root).
FROM nats:2.14.11-alpine
RUN mkdir /data && chown 10001:10001 /data
COPY deploy/events/nats.conf /etc/nats/nats.conf
USER 10001:10001
CMD ["-c", "/etc/nats/nats.conf"]
