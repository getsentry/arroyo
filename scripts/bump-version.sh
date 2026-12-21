#!/bin/bash
set -eux

OLD_VERSION="${1}"
NEW_VERSION="${2}"

echo "Current version: $OLD_VERSION"
echo "Bumping version: $NEW_VERSION"

function replace() {
    ! grep "$2" $3
    perl -i -pe "s/$1/$2/g" $3
    grep "$2" $3  # verify that replacement was successful
}

replace "^version = \".*?\"" "version = \"$NEW_VERSION\"" Cargo.toml
# The Python package takes its version from here.
replace "^version = \".*?\"" "version = \"$NEW_VERSION\"" rust-arroyo-py/Cargo.toml
