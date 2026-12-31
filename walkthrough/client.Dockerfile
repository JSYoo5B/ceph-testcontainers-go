# Builds the go-ceph client of one walkthrough, the directory named by CLIENT.
# It compiles against the librados and librbd headers of the Ceph release in
# the final image. The walkthrough's test builds this image by itself.
FROM golang:1.26 AS go

FROM quay.io/ceph/ceph:v20.2.6 AS build
COPY --from=go /usr/local/go /usr/local/go
ENV PATH=/usr/local/go/bin:$PATH
RUN printf '[ceph]\nname=ceph\nbaseurl=https://download.ceph.com/rpm-20.2.6/el9/$basearch\ngpgcheck=1\ngpgkey=https://download.ceph.com/keys/release.asc\n' > /etc/yum.repos.d/ceph.repo && \
    dnf -y -q --disablerepo='*' --enablerepo=ceph install librados-devel librbd-devel
WORKDIR /src
COPY go.mod go.sum ./
# The client does not use the fixture library, which is outside this context.
RUN go mod edit -dropreplace=github.com/JSYoo5B/ceph-testcontainers-go -droprequire=github.com/JSYoo5B/ceph-testcontainers-go && \
    go mod download github.com/ceph/go-ceph
ARG CLIENT
COPY ${CLIENT} ./client
RUN CGO_ENABLED=1 go build -mod=mod -o /usr/local/bin/client ./client

FROM quay.io/ceph/ceph:v20.2.6
COPY --from=build /usr/local/bin/client /usr/local/bin/client
