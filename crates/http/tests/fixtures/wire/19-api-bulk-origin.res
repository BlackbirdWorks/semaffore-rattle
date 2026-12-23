HTTP/1.1 200 OK
content-type: application/json
etag: "485-349295c645b2894b2443913608a5d2200379bc04"
content-length: 485
x-content-type-options: nosniff
x-semaphore-version: v0.1.0
x-gofeatureflag-version: v0.1.0
vary: Authorization, X-API-Key, Origin
cache-control: private, no-store
access-control-allow-origin: *
access-control-expose-headers: ETag, Retry-After
connection: close
date: <date>

{"flags":[{"key":"number","value":1,"reason":"STATIC","variant":"a"},{"key":"off","reason":"DISABLED","variant":"SdkDefault"},{"key":"plain","value":true,"reason":"STATIC","variant":"on","metadata":{"n":3,"owner":"a\u003cb\u003e\u0026c","semaphore_cacheable":"nope","weight":1}},{"key":"ruled","value":"alpha","reason":"TARGETING_MATCH","variant":"a","metadata":{"evaluatedRuleName":"vips"}},{"key":"split","value":{"f":1.5e+300,"k":[1,2,"z\u003c"]},"reason":"STATIC","variant":"b"}]}
