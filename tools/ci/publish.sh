#!/usr/bin/env bash
# Publishes this run's builds, each as one index for amd64 and arm64: the
# default image and the one for Talos.
# Needs REPO, the GITHUB_* variables of a push, and skopeo and docker logged
# in to the registry.
# Usage: publish.sh ARCHIVE_DIR
set -euo pipefail

dir=$1
: "${REPO:?}" "${GITHUB_SHA:?}" "${GITHUB_REF:?}"
# Registry references are lowercase only; an owner need not be.
REPO=${REPO,,}

# Nodes hold the first build of a sha tag for good, and a rebuild has another
# digest: a rerun or a release never replaces it.
publish() { # publish TAG AMD64_ARCHIVE ARM64_ARCHIVE
    local ref=$REPO:$1 found
    if found=$(skopeo inspect --raw "docker://$ref" 2>&1); then
        echo "$ref is published already"
        return
    fi
    grep -q "manifest unknown" <<< "$found" || { echo "$found"; exit 1; }
    # --all: each index as built, attestation included, digests unchanged.
    skopeo copy --all "oci-archive:$dir/$2" "docker://$ref-amd64"
    skopeo copy --all "oci-archive:$dir/$3" "docker://$ref-arm64"
    docker buildx imagetools create -t "$ref" "$ref-amd64" "$ref-arm64"
}
move() { skopeo copy --all "docker://$REPO:$1" "docker://$REPO:$2"; } # move FROM TO

sha=sha-${GITHUB_SHA::7}
publish "$sha" r-drbd.tar arm64.tar
publish "talos-$sha" talos-amd64.tar talos-arm64.tar

case $GITHUB_REF in
    refs/tags/*) move "$sha" "${GITHUB_REF_NAME:?}" ;;
    refs/heads/main)
        # The run of an older merge can end last.
        head=$(git ls-remote "${GITHUB_SERVER_URL:?}/${GITHUB_REPOSITORY:?}" refs/heads/main | cut -f1)
        if [ "$head" = "$GITHUB_SHA" ]; then
            move "$sha" latest
            move "talos-$sha" talos-latest
        else
            echo "main is at $head: latest and talos-latest are left to its run"
        fi
        ;;
esac
