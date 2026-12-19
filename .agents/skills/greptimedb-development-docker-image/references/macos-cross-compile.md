# Build a Linux amd64 executable on macOS

Run these commands from the selected GreptimeDB worktree. The compiler runs
on macOS and produces a Linux ELF executable for the image. Docker Desktop
handles image packaging separately.

## Check the toolchain

```bash
rustup target list --installed
command -v x86_64-linux-gnu-gcc
x86_64-linux-gnu-gcc -print-sysroot
```

If a component is missing, get confirmation before installing it. Install
only the missing components. Rust targets belong to the active toolchain,
so check again when the worktree's pinned Rust version changes.

```bash
brew install messense/macos-cross-toolchains/x86_64-unknown-linux-gnu
rustup target add x86_64-unknown-linux-gnu
```

## Build with the repository helper

After the image workflow's build confirmation, run the helper once. This
example builds the open-source binary with the default image profile. Use the
selected package, binary, profile and features for other builds. If Cargo
already has the GNU tools configured, omit the environment assignments.

```bash
skill=.agents/skills/greptimedb-development-docker-image
CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++ \
AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar \
RANLIB_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ranlib \
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
"$skill/scripts/build_binary.sh" \
  --source "$PWD" --package cmd --bin greptime --profile nightly \
  --target x86_64-unknown-linux-gnu
```

Use the collector's `expected_binary.path` for packaging. With the default
target directory and the example above, inspect the executable with:

```bash
bin=target/x86_64-unknown-linux-gnu/nightly/greptime
file "$bin"
x86_64-linux-gnu-readelf -d "$bin" | grep NEEDED
x86_64-linux-gnu-readelf -V "$bin" | grep -oE 'GLIBC_[0-9.]+' | sort -Vu | tail -1
```

Expect a 64-bit x86-64 ELF. Compare the required libraries and highest
glibc symbol version with the runtime image. Return to the
[image workflow](../SKILL.md) to prepare the build context.

## Troubleshoot missing jemalloc symbols

If the linker reports undefined references to `mallocx`, `sdallocx` or
`mallctl`, inspect `build/tikv-jemalloc-sys-*/output` under the target's
profile directory. Check which archiver configure selected. For example:

```bash
profile_dir=target/x86_64-unknown-linux-gnu/nightly
for archive in "$profile_dir"/build/tikv-jemalloc-sys-*/out/lib/libjemalloc_pic.a; do
  x86_64-linux-gnu-ar t "$archive" | head
done
```

An empty archive can result from using Apple's archiver on Linux objects.
Check that `x86_64-unknown-linux-gnu-ar` and `x86_64-unknown-linux-gnu-ranlib`
are on PATH before rebuilding the affected dependency.
