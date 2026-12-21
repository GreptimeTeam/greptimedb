#!/usr/bin/env bash
set -eu

# Make also accepts raw Cargo flags through CARGO_BUILD_EXTRA_OPTS.
profile=dev
# nextest uses --profile for its own test settings.
profile_option=--profile
previous=
for arg in "$@"; do
    case "$arg" in
        --release|-r) exec "$@" ;;
        nextest) profile_option=--cargo-profile ;;
        "$profile_option"=*) profile=${arg#*=} ;;
        --) break ;;
        *) if [[ $previous == "$profile_option" ]]; then profile=$arg; fi ;;
    esac
    previous=$arg
done
case "$profile" in
    dev|test|ci) ;;
    *) exec "$@" ;;
esac

# Keep the unstable flag local to development commands until the pinned Rust
# enables the new trait solver by default (rust-lang/rust#164209).
export RUSTC_BOOTSTRAP=1
flag=-Znext-solver=globally
if [[ -n ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
    export CARGO_ENCODED_RUSTFLAGS="${CARGO_ENCODED_RUSTFLAGS:+$CARGO_ENCODED_RUSTFLAGS$'\x1f'}$flag"
else
    flags=${RUSTFLAGS-${CARGO_BUILD_RUSTFLAGS:-}}
    export RUSTFLAGS="${flags:+$flags }$flag"
fi
exec "$@"
