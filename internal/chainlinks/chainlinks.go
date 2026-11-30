// Package chainlinks lets the api server constructors take named links out of a server chain, so raw routes run the
// same tracing, metadata and locale middleware as contract endpoints. Package mw sets Pick when it is initialised; it
// lives under internal so picking links stays an implementation detail of the server, not a second way to build a
// chain.
package chainlinks

import "github.com/go-kratos/kratos/v3/middleware"

// Pick returns, in chain order, the middleware of the named slots that chain (a *mw.Chain) has; missing slots are
// skipped. Set by package mw; any program that links the api package also links mw.
var Pick func(chain any, slots ...string) []middleware.Middleware
