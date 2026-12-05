//go:build scenario

package scenario

import (
	"fmt"
	"testing"
	"time"
)

// overTLS is s with the run's broker reached over TLS at port, verified against tls.authority, the
// run's authority, for the name in the broker's address.
func overTLS(s settings, port int) settings {
	return s.set("kafka.brokers", []string{fmt.Sprintf("%s:%d", kafkaHost, port)}).set("kafka.tls", true)
}

// In the VM profile an instance reaches Kafka over TLS, and verifies each broker's certificate
// against the installation's certificate authority, tls.authority, for the name in the broker's
// address (ticket T19). It consumes and sends over TLS. With a broker that another authority
// certified, its signal kafka fails, and the instance stays ready, as for any broker that it cannot
// reach.
func TestAnInstanceReachesKafkaOverTLSWithTheInstallationsAuthority(t *testing.T) {
	t.Run("the installation's authority", func(t *testing.T) {
		t.Parallel()
		n, _, invitation := sendingScenario(t, overTLS(defaults(t), kafkaTLSPort))
		n.eventually(t, "the kafka signal never passed over TLS", func(r readiness) bool {
			return r.Ready && passed(t, r, "kafka")
		})

		publish(t, invitation.issued())

		waitMessagesTo(t, invitation.address, 1)
	})
	t.Run("another authority", func(t *testing.T) {
		t.Parallel()
		n := start(t, overTLS(defaults(t), kafkaForeignPort))

		// Once the mail server's signal has passed, the probes have run; the signal kafka fails then,
		// and still a probe round later. The readiness answer shows no trace of a single probe, so
		// only a round's time shows that the next probe of Kafka has answered too.
		n.eventually(t, "the mail signal never passed", func(r readiness) bool {
			ok, _ := r.check(t, "kafka")
			return r.Ready && !ok && passed(t, r, "mail")
		})
		time.Sleep(probeRound)
		if ok, _ := n.readiness(t).check(t, "kafka"); ok {
			t.Errorf("the kafka signal passed with a broker that another authority certified")
		}
	})
}

// probeRound is one round of an instance's probes of its neighbours, which it repeats every few
// seconds (design, section 10): its interval of 5 s and a second for the probes themselves.
const probeRound = 6 * time.Second
