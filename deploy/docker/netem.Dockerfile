# tc and ip for the network fault experiments.
FROM alpine:3.22
RUN apk add --no-cache iproute2-minimal iproute2-tc
