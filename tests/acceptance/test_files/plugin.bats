load "$LIB_BATS_ASSERT/load.bash"
load "$LIB_BATS_SUPPORT/load.bash"

@test "verify metadata in versions.json file after plugin install" {
  # Ensure chaos plugin is installed (it should already be in acceptance tests)
  run tailpipe plugin list --output json
  echo $output
  
  # Verify chaos plugin is in the list
  assert_output --partial "hub.tailpipe.io/plugins/turbot/chaos@latest"
  
  # Read the versions.json file
  versions_file="$TAILPIPE_INSTALL_DIR/plugins/versions.json"
  
  # Verify the file exists
  [ -f "$versions_file" ]
  
  # Read the file content
  versions_content=$(cat "$versions_file")
  echo "Versions file content: $versions_content"
  
  # Extract metadata for chaos plugin using jq
  chaos_plugin_key="hub.tailpipe.io/plugins/turbot/chaos@latest"
  
  # Verify that metadata exists for the chaos plugin
  metadata_exists=$(echo "$versions_content" | jq -r --arg key "$chaos_plugin_key" '.plugins | has($key) and (.[$key] | has("metadata"))')
  assert_equal "$metadata_exists" "true"
  
  # Verify tables metadata - chaos plugin should have specific tables
  tables=$(echo "$versions_content" | jq -r --arg key "$chaos_plugin_key" '.plugins[$key].metadata.tables // [] | sort | join(",")')
  assert_equal "$tables" "chaos_all_columns,chaos_date_time,chaos_struct_columns"
  
  # Verify sources metadata - chaos plugin should have specific sources  
  sources=$(echo "$versions_content" | jq -r --arg key "$chaos_plugin_key" '.plugins[$key].metadata.sources // [] | sort | join(",")')
  assert_equal "$sources" "chaos_all_columns,chaos_date_time,chaos_struct_columns"
}

@test "verify format types and presets metadata exists in versions.json file after plugin install" {
  # Read the versions.json file
  versions_file="$TAILPIPE_INSTALL_DIR/plugins/versions.json"
  
  # Verify the file exists
  [ -f "$versions_file" ]
  
  # Read the file content
  versions_content=$(cat "$versions_file")
  echo "Versions file content: $versions_content"
  
  # Test format_types and format_presets from core plugin (which has them)
  core_plugin_key="hub.tailpipe.io/plugins/turbot/core@latest"

  # Verify format_types content - should contain the expected types
  format_types=$(echo "$versions_content" | jq -r --arg key "$core_plugin_key" '.plugins[$key].metadata.format_types // [] | sort | join(",")')
  assert_equal "$format_types" "delimited,grok,jsonl,regex"

  # Verify format_presets content - should contain the expected presets
  format_presets=$(echo "$versions_content" | jq -r --arg key "$core_plugin_key" '.plugins[$key].metadata.format_presets // [] | sort | join(",")')
  assert_equal "$format_presets" "delimited.default,jsonl.default"
}

# aws 0.14.2 as published on ghcr: a digest names its bytes for good, so this one never changes
AWS_DIGEST="sha256:9a08f612d239699618ed36712cf0571045bb611349d7c871dc068056b61824a3"
AWS_DIGEST_KEY="hub.tailpipe.io/plugins/turbot/aws@sha256-9a08f612d239699618ed36712cf0571045bb611349d7c871dc068056b61824a3"

# a test of a plugin pinned by digest leaves none behind
teardown() {
  if [[ "$BATS_TEST_DESCRIPTION" == *digest* ]]; then
    tailpipe plugin uninstall aws@$AWS_DIGEST || true
  fi
}

@test "plugin install by digest installs exactly that image and records the digest" {
  run tailpipe plugin install aws@$AWS_DIGEST --progress=false
  echo $output
  assert_success
  assert_output --partial "Installed plugin"

  # the install record holds the digest and the version of the image
  versions_file="$TAILPIPE_INSTALL_DIR/plugins/versions.json"
  image_digest=$(jq -r --arg key "$AWS_DIGEST_KEY" '.plugins[$key].image_digest' "$versions_file")
  assert_equal "$image_digest" "$AWS_DIGEST"
  version=$(jq -r --arg key "$AWS_DIGEST_KEY" '.plugins[$key].version' "$versions_file")
  assert_equal "$version" "0.14.2"
}

@test "plugin list shows the version of a plugin installed by digest" {
  run tailpipe plugin install aws@$AWS_DIGEST --progress=false
  assert_success

  run tailpipe plugin list --output json
  echo $output
  assert_success
  version=$(echo "$output" | jq -r --arg key "$AWS_DIGEST_KEY" '.[] | select(.name == $key) | .version')
  assert_equal "$version" "0.14.2"
}

@test "plugin update and update --all leave a plugin installed by digest as it is and say it is pinned" {
  run tailpipe plugin install aws@$AWS_DIGEST --progress=false
  assert_success

  run tailpipe plugin update aws@$AWS_DIGEST
  echo $output
  assert_success
  assert_output --partial "Pinned by digest"

  run tailpipe plugin update --all
  echo $output
  assert_success
  assert_output --partial "Pinned by digest"

  # still installed, as it was
  versions_file="$TAILPIPE_INSTALL_DIR/plugins/versions.json"
  image_digest=$(jq -r --arg key "$AWS_DIGEST_KEY" '.plugins[$key].image_digest' "$versions_file")
  assert_equal "$image_digest" "$AWS_DIGEST"
  version=$(jq -r --arg key "$AWS_DIGEST_KEY" '.plugins[$key].version' "$versions_file")
  assert_equal "$version" "0.14.2"
}

@test "plugin install of a digest that is not in the registry fails and names the digest" {
  missing="sha256:0000000000000000000000000000000000000000000000000000000000000000"
  run tailpipe plugin install aws@$missing --progress=false
  echo $output
  assert_failure
  assert_output --partial "$missing"
}

@test "plugin install of a malformed digest fails and names it" {
  run tailpipe plugin install aws@sha256:abc --progress=false
  echo $output
  assert_failure
  assert_output --partial "invalid image digest"
  assert_output --partial "sha256:abc"
}
