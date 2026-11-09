// Command calibration consumes recorder snapshots, fits an IV surface per window
// and publishes it back to RabbitMQ with the surface id that keys its R2 row.
package main

import "example/calibration"

func main() {
	if err := calibration.Main(nil); err != nil {
		panic(err)
	}
}
