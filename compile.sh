cmake . -DTRANSPORT=infiniband -DROCE=on -DPERF=ON -DCMAKE_POLICY_VERSION_MINIMUM=3.5
make -j4 baseApp kv_cache
