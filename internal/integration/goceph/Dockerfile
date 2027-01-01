# The go-ceph programs of this repository, compiled against the client libraries
# of one Ceph release. The build context is the repository root.
#
#   vet      go vet of the go-ceph probe and the walkthroughs (make goceph-vet)
#   client   the probe in the official image             (make goceph-images)
#   runner   the same with the test binary, for run.py  (make goceph-images)
ARG CEPH_RELEASE
FROM golang:1.26 AS go

FROM quay.io/ceph/ceph:v${CEPH_RELEASE} AS source
ARG CEPH_RELEASE
COPY --from=go /usr/local/go /usr/local/go
ENV PATH=/usr/local/go/bin:$PATH GOWORK=off GOFLAGS=-mod=readonly
RUN printf '[ceph]\nname=ceph\nbaseurl=https://download.ceph.com/rpm-%s/el%s/$basearch\ngpgcheck=1\ngpgkey=https://download.ceph.com/keys/release.asc\n' \
        "$CEPH_RELEASE" "$(rpm -E %rhel)" > /etc/yum.repos.d/ceph.repo && \
    dnf -y -q --disablerepo='*' --enablerepo=ceph install librados-devel librbd-devel libcephfs-devel
WORKDIR /src
COPY . .

FROM source AS vet
RUN --mount=type=cache,target=/root/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd internal/integration/goceph/probe && CGO_ENABLED=1 go vet ./...
RUN --mount=type=cache,target=/root/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd walkthrough && CGO_ENABLED=1 go vet ./...

FROM source AS build
RUN --mount=type=cache,target=/root/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd internal/integration/goceph/probe && CGO_ENABLED=1 go build -o /out/go-ceph-probe . && \
    cd /src && CGO_ENABLED=0 go test -c -o /out/integration.test ./internal/integration

FROM quay.io/ceph/ceph:v${CEPH_RELEASE} AS client
COPY --from=build /out/go-ceph-probe /usr/local/bin/go-ceph-probe

FROM client AS runner
COPY --from=build /out/integration.test /usr/local/bin/integration.test
ENTRYPOINT ["/usr/local/bin/integration.test"]
