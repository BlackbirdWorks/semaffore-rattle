HTTP/1.1 200 OK
content-type: application/json
content-length: <length>
x-content-type-options: nosniff
x-semaphore-version: v0.1.0
x-gofeatureflag-version: v0.1.0
connection: close
date: <date>

{"cacheRefresh":"0001-01-01T00:00:00Z","config":{"flagSources":{"lastPass":"<lastPass>","contentChecksum":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","objects":[],"invalid":[],"generation":1,"passes":1,"failures":0,"passesSeen":1,"flagSets":0,"flags":0},"reloads":{"applied":1,"ignored":1,"rejected":0},"staleness":{"lastConfirmed":"<lastConfirmed>","lastSuccessfulReload":"<lastSuccessfulReload>","ageSeconds":<age>},"lastReload":{"at":"<at>","outcome":"applied","code":"applied","generation":1},"lastApplied":{"at":"<at>","outcome":"applied","code":"applied","generation":1},"flagSets":[],"objects":[],"withdrawn":[],"pendingRestart":[],"public":{"sets":[],"flags":0,"present":false},"state":{"lastSaveError":"","saves":0,"saveErrors":0,"keptFlags":0,"enabled":false},"disabledAdminKeys":0,"generation":1,"snapshot":1},"openTelemetry":{"reason":"no endpoint or exporter configured","enabled":false}}
