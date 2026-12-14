load "$LIB_BATS_ASSERT/load.bash"
load "$LIB_BATS_SUPPORT/load.bash"

# A source or connection block with a field its type does not have makes 'tailpipe collect' fail before it
# collects anything, with an error naming the field and where it is in the config.
# The plugin reports the field (from plugin SDK v0.11.0): tailpipe must hand it the config at the place it has in the file.

@test "unknown field in a source block fails collect before collecting" {
  # the typo is on line 12, after other fields of the source and some comments
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/unknown_source_field.tpc
format "delimited" "unknown_source_field" {
}

partition "unknown_source_field" "p" {
  source "file" {
    paths = ["$SOURCE_FILES_DIR/custom_logs/"]
    file_layout = "transform_data.csv"

    # not a field of the file source
    # (a typo for paths)

    pathz = ["$SOURCE_FILES_DIR/custom_logs/"]
    format = format.delimited.unknown_source_field
  }
}

table "unknown_source_field" {
  format = format.delimited.unknown_source_field
  column "tp_timestamp" {
    source = "timestamp"
    type = "timestamp"
  }
}
EOF

  run tailpipe collect unknown_source_field.p --progress=false
  echo $output

  assert_failure
  assert_output --partial "collection error"
  assert_output --partial "\"pathz\" is not expected here"
  # the file and line of the field
  assert_output --partial "unknown_source_field.tpc:12,"
  # the collection did not start
  refute_output --partial "Collecting logs for"

  rm -f $TAILPIPE_INSTALL_DIR/config/unknown_source_field.tpc
}

@test "unknown field in a connection block fails collect before collecting" {
  # the typo is on line 5
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/unknown_connection_field.tpc
connection "aws" "unknown_field" {
  # the profile to use
  profile = "default"

  regionz = "us-east-1"
}

partition "aws_cloudtrail_log" "unknown_connection_field" {
  source "aws_s3_bucket" {
    connection = connection.aws.unknown_field
    bucket     = "my-bucket"
  }
}
EOF

  run tailpipe collect aws_cloudtrail_log.unknown_connection_field --progress=false
  echo $output

  assert_failure
  assert_output --partial "collection error"
  assert_output --partial "\"regionz\" is not expected here"
  assert_output --partial "unknown_connection_field.tpc:5,"
  refute_output --partial "Collecting logs for"

  rm -f $TAILPIPE_INSTALL_DIR/config/unknown_connection_field.tpc
}

@test "a source block with only valid fields still collects" {
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/valid_source_fields.tpc
format "delimited" "valid_source_fields" {
}

partition "valid_source_fields" "p" {
  source "file" {
    paths = ["$SOURCE_FILES_DIR/custom_logs/"]
    file_layout = "transform_data.csv"
    format = format.delimited.valid_source_fields
  }
}

table "valid_source_fields" {
  format = format.delimited.valid_source_fields
  column "tp_timestamp" {
    source = "timestamp"
    type = "timestamp"
  }
}
EOF

  run tailpipe collect valid_source_fields.p --progress=false
  echo $output

  assert_success
  assert_output --partial "Collecting logs for"
  refute_output --partial "is not expected here"

  rm -f $TAILPIPE_INSTALL_DIR/config/valid_source_fields.tpc
}
