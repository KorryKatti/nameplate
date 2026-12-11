FROM golang:1.26-alpine AS build
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o nameplate .

FROM alpine:3.20
WORKDIR /app

COPY --from=build /app/nameplate /app/nameplate

EXPOSE 8080
CMD ["/app/nameplate"]
