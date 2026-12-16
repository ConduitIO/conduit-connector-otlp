package main

import (
	otlp "github.com/conduitio/conduit-connector-otlp"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

func main() {
	sdk.Serve(otlp.Connector)
}
