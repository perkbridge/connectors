// Command bybit is PerkBridge's connector to Bybit's USDT perpetual futures.
package main

import (
	"github.com/perkbridge/connector-go/connector"

	"github.com/perkbridge/connectors/bybit/internal/venue"
)

func main() { connector.Serve(venue.New(nil)) }
