FROM golang:1.23-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /edgecascade .
FROM alpine:3.21
RUN adduser -D -u 10001 app
COPY --from=build /edgecascade /usr/local/bin/edgecascade
USER app
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/edgecascade"]
