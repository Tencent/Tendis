add_executable(ldb_tendis ldb_tendis.cpp)
target_link_libraries(ldb_tendis record rocksdb lz4_static "-static-libgcc -static-libstdc++ -Wl,--no-as-needed -Wl,--whole-archive -ldl -Wl,--no-whole-archive -pthread -march=native")
