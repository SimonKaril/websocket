/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/. */

package sse

import (
	"context"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"net/http"
	"net/url"
	"sync"
)

// Subscriber ...
type Subscriber struct {
	Ctx         context.Context
	UserId      int64
	Request     *http.Request
	URL         *url.URL
	Filter      map[string]bool
	Data        interface{}
	UserIp      string
	quit        chan *Subscriber
	connection  chan *Event
	removed     chan struct{}
	eventid     int
	muSub       sync.RWMutex
	KafkaBroker broker.Broker
	RedisCli    *redis.Redis
}

// Close will let the stream know that the clients connection has terminated
func (s *Subscriber) Close() {
	s.muSub.Lock()
	defer s.muSub.Unlock()
	s.quit <- s
	if s.removed != nil {
		<-s.removed
	}
}

func (s *Subscriber) SetFilter(names ...string) error {
	s.muSub.Lock()
	defer s.muSub.Unlock()
	for _, name := range names {
		s.Filter[name] = true
	}
	return nil
}

func (s *Subscriber) CheckFilter(name string) bool {
	s.muSub.RLock()
	defer s.muSub.RUnlock()
	return s.Filter[name]
}

func (s *Subscriber) Publish(event *Event) {
	s.muSub.Lock()
	defer s.muSub.Unlock()
	s.connection <- event
}
