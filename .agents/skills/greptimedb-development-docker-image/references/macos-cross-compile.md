# Build Linux amd64 and arm64 executables on macOS

Run these commands from the selected GreptimeDB worktree. The compiler runs
on macOS and produces a Linux ELF executable for the image.

## Select the target

Set `arch` for the **image platform** in the same shell as the commands below.
Even on Apple Silicon, the native macOS compiler produces Mach-O executables.

| Image platform | Shell assignment | Rust target |
| --- | --- | --- |
| `linux/amd64` | `arch=x86_64` | `x86_64-unknown-linux-gnu` |
| `linux/arm64` | `arch=aarch64` | `aarch64-unknown-linux-gnu` |

## Check the toolchain

```bash
target="${arch}-unknown-linux-gnu"
prefix="${arch}-linux-gnu"
rustup target list --installed
command -v "$prefix-gcc"
"$prefix-gcc" -print-sysroot
```

If a component is missing, get confirmation before installing it. Install
only the missing components. Rust targets belong to the active toolchain,
so check again when the worktree's pinned Rust version changes.

```bash
brew install "messense/macos-cross-toolchains/$target"
rustup target add "$target"
```

## Build with the repository helper

After the image workflow's build confirmation, run the helper once. This
example builds the open-source binary with the default image profile. Use the
selected package, binary, profile and features for other builds. If Cargo
already has the GNU tools configured, omit the environment assignments.

```bash
skill=.agents/skills/greptimedb-development-docker-image
suffix="${arch}_unknown_linux_gnu"
linker_var=$(printf 'CARGO_TARGET_%s_LINKER' "$suffix" | tr '[:lower:]' '[:upper:]')
env "CC_$suffix=$prefix-gcc" \
    "CXX_$suffix=$prefix-g++" \
    "AR_$suffix=$prefix-ar" \
    "RANLIB_$suffix=$prefix-ranlib" \
    "$linker_var=$prefix-gcc" \
  "$skill/scripts/build_binary.sh" \
  --source "$PWD" --package cmd --bin greptime --profile nightly \
  --target "$target"
```

Use the collector's `expected_binary.path` for packaging. With the default
target directory and the example above, inspect the executable with:

```bash
bin=target/$target/nightly/greptime
file "$bin"
"$prefix-readelf" -d "$bin" | grep NEEDED
"$prefix-readelf" -V "$bin" | grep -oE 'GLIBC_[0-9.]+' | sort -Vu | tail -1
```

Expect a 64-bit ELF for x86-64 (amd64) or AArch64 (arm64). Compare the
required libraries and highest glibc symbol version with the runtime image.
Return to the
[image workflow](../SKILL.md) to prepare the build context.

## Troubleshoot missing jemalloc symbols

If the linker reports undefined references to `mallocx`, `sdallocx` or
`mallctl`, inspect `build/tikv-jemalloc-sys-*/output` under the target's
profile directory. Check which archiver configure selected. For example:

```bash
profile_dir=target/$target/nightly
for archive in "$profile_dir"/build/tikv-jemalloc-sys-*/out/lib/libjemalloc_pic.a; do
  "$prefix-ar" t "$archive" | head
done
```

An empty archive can result from using Apple's archiver on Linux objects.
Check that `${target}-ar` and `${target}-ranlib` are on PATH
before rebuilding the affected dependency.
