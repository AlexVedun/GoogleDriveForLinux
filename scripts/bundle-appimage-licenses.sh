#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

app_dir="${1:?usage: bundle-appimage-licenses.sh APPDIR < SOURCE_PATHS}"
doc_dir="$app_dir/usr/share/doc/google-drive-linux"
license_dir="$doc_dir/licenses/system"
report="$doc_dir/licenses/system-components.tsv"

# Ubuntu runners can have both commands installed. Select the host's native
# package database rather than checking for the rpm executable alone.
. /etc/os-release
case " ${ID:-} ${ID_LIKE:-} " in
    *" debian "*|*" ubuntu "*) backend=deb ;;
    *" fedora "*|*" rhel "*|*" suse "*) backend=rpm ;;
    *)
        echo "Unsupported distribution for AppImage license inventory: ${ID:-unknown}" >&2
        exit 1
        ;;
esac

deb_owners() {
    local source="$1" candidate canonical owners
    canonical="$(realpath -e -- "$source")" || return 1
    # On merged-/usr systems, dpkg may still record the path under /lib.
    for candidate in "$canonical" "${canonical#/usr}" "$source"; do
        if owners="$(dpkg-query -S -- "$candidate" 2>/dev/null | awk -v path="$candidate" '
            $0 !~ /^diversion / && substr($0, length($0) - length(path) - 1) == ": " path {
                print substr($0, 1, length($0) - length(path) - 2)
            }')" && [[ -n "$owners" ]]; then
            printf '%s\n' "$owners" | tr ',' '\n' | sed 's/^ *//'
            return
        fi
    done
    return 1
}

declare -A packages=()
# The package script supplies the originals used to restore the bundled ELF
# files. NUL delimiters preserve paths containing spaces.
while IFS= read -r -d '' source; do
    if [[ "$backend" == deb ]]; then
        owners="$(deb_owners "$source")" || {
            printf 'No installed Debian package owns bundled source: %s\n' "$source" >&2
            exit 1
        }
        while IFS= read -r package; do
            packages["$package"]=""
        done <<< "$owners"
    else
        canonical="$(realpath -e -- "$source")"
        owner="$(rpm -qf --qf '%{NAME}\t%{LICENSE}\n' "$canonical" 2>/dev/null ||
            rpm -qf --qf '%{NAME}\t%{LICENSE}\n' "$source")" || {
            printf 'No installed RPM package owns bundled source: %s\n' "$source" >&2
            exit 1
        }
        packages["${owner%%$'\t'*}"]="${owner#*$'\t'}"
    fi
done

if (( ${#packages[@]} == 0 )); then
    echo "No bundled system packages found" >&2
    exit 1
fi

mkdir -p "$license_dir"
if [[ "$backend" == deb ]]; then
    printf 'package\tcopyright-file\n' > "$report"
    # Debian copyright notices can refer to the full texts in this directory.
    cp -RL -- /usr/share/common-licenses "$license_dir/common-licenses"
else
    printf 'package\tlicense-expression\n' > "$report"
fi
while IFS= read -r package; do
    if [[ "$backend" == deb ]]; then
        notice="/usr/share/doc/${package%%:*}/copyright"
        if [[ ! -s "$notice" ]]; then
            printf 'Missing copyright file for Debian package %s: %s\n' "$package" "$notice" >&2
            exit 1
        fi
        mkdir -p "$license_dir/$package"
        install -m 0644 "$notice" "$license_dir/$package/copyright"
        printf '%s\t%s\n' "$package" "system/$package/copyright" >> "$report"
    else
        package_files="$(rpm -ql "$package")"
        while IFS= read -r source; do
            [[ "$source" == /usr/share/licenses/* && -f "$source" ]] || continue
            destination="$license_dir/${source#/usr/share/licenses/}"
            mkdir -p "$(dirname "$destination")"
            install -m 0644 "$source" "$destination"
        done <<< "$package_files"
        printf '%s\t%s\n' "$package" "${packages[$package]}" >> "$report"
    fi
done < <(printf '%s\n' "${!packages[@]}" | sort)

printf 'Bundled license inventory for %d system packages (%s).\n' "${#packages[@]}" "$backend"
