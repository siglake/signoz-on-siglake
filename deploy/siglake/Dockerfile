# This fork's server in the released community image of the SigNoz it is a fork of, in place of that image's own. The web
# pages are the image's: the fork changes nothing under frontend/. From the root of the checkout:
#
#   docker build -f deploy/siglake/Dockerfile -t signoz-on-siglake:v0.157.0 .
ARG SIGNOZ=v0.157.0

FROM golang:1.27-bookworm AS build
ARG SIGNOZ
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY pkg pkg
RUN CGO_ENABLED=0 go build -C cmd/community -tags timetzdata -o /out/signoz-community \
    -ldflags "-s -w -X github.com/SigNoz/signoz/pkg/version.version=${SIGNOZ}-siglake -X github.com/SigNoz/signoz/pkg/version.variant=community"

FROM signoz/signoz-community:${SIGNOZ}
COPY --from=build /out/signoz-community /root/signoz-community
