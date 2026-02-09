# To Run
```
cmake .\
  -DCMAKE_TOOLCHAIN_FILE=/home/megafeet/dev/RL/vcpkg/scripts/buildsystems/vcpkg.cmake \
  -DVCPKG_TARGET_TRIPLET=x64-linux \
  -DCMAKE_BUILD_TYPE=Release
make -j$(nproc)
```

change CMakeLists.txt with AI tool.

comment out the outdated --crash_on_fatal_log=${FLAGS_crash_on_fatal} \ args in sh file.