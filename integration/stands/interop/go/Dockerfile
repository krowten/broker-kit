FROM golang:1.27.4-alpine3.23
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN go vet ./... && go build -o /usr/local/bin/payments .
ENTRYPOINT ["payments"]
