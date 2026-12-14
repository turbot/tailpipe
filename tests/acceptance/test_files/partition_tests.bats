load "$LIB_BATS_ASSERT/load.bash"
load "$LIB_BATS_SUPPORT/load.bash"

@test "verify partition with filter" {
  # Create a test partition configuration with filter
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/filter_test.tpc
partition "chaos_all_columns" "filter_test_1" {
  filter = "id % 2 = 0"
  source "chaos_all_columns" {
    row_count = 10
  }
}
EOF

  # Run tailpipe collect
  tailpipe collect chaos_all_columns.filter_test_1 --progress=false

  # Run tailpipe query and verify the filtered data
  run tailpipe query "select count(*) as count from chaos_all_columns" --output csv
  echo $output

  # Based on actual output - should be 5 rows (half of 10)
  assert_equal "$output" "count
5"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/filter_test.tpc
}

@test "verify duplicate partition names" {
  # Create a test partition configuration with duplicate partition names
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/duplicate_test.tpc
partition "chaos_all_columns" "duplicate_test_1" {
  source "chaos_all_columns" {
    row_count = 5
  }
}

partition "chaos_all_columns" "duplicate_test_1" {
  source "chaos_all_columns" {
    row_count = 10
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect chaos_all_columns.duplicate_test_1 --progress=false
  echo $output

  # Verify that the output contains the specific error message about duplicate partition
  assert_output --partial "partition duplicate_test_1 already exists for table chaos_all_columns"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/duplicate_test.tpc
}

@test "verify invalid filter syntax" {
  # Create a test partition configuration with invalid filter
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/invalid_filter_test.tpc
partition "chaos_all_columns" "invalid_filter_test_1" {
  filter = "invalid_column = 1"  # This column doesn't exist
  source "chaos_all_columns" {
    row_count = 5
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect chaos_all_columns.invalid_filter_test_1 --progress=false
  echo $output

  # Verify that the output contains the specific error message about the invalid filter
  assert_output --partial "Binder Error: Referenced column \"invalid_column\" not found in FROM clause!"
  assert_output --partial "Errors:   5"  # Verify that there were errors in processing

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/invalid_filter_test.tpc
}

@test "verify non-existent source reference" {
  # Create a test partition configuration with non-existent source
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/invalid_source_test.tpc
partition "chaos_all_columns" "invalid_source_test" {
  source "non_existent_source" {
    row_count = 5
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect chaos_all_columns.invalid_source_test --progress=false
  echo $output

  # Verify that the output contains the specific error message about the non-existent source
  assert_output --partial "error starting plugin 'non' required for source 'non_existent_source'"
  assert_output --partial "no plugin installed matching 'non'"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/invalid_source_test.tpc
}

@test "verify missing source block from partition" {
  skip "Re-enable after fixing the issue with missing source block"
  # Create a test partition configuration without a source block
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/missing_source_test.tpc
partition "chaos_all_columns" "missing_source_test" {
  # Intentionally missing source block
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect chaos_all_columns.missing_source_test --progress=false
  echo $output

  # Verify that the output contains the specific error message about missing source
  assert_output --partial "Partition chaos_all_columns.missing_source_test is missing required source block"
  assert_output --partial "A source block is required for every partition to specify the data source"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/missing_source_test.tpc
}

@test "verify partition with non-existent table name" {
  # Create a test partition configuration with a non-existent table name
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/invalid_table_test.tpc
partition "non_existent_table" "test_partition" {
  source "chaos_all_columns" {
    row_count = 10
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect non_existent_table.test_partition --progress=false
  echo $output

  # Verify that the output contains the specific error message about invalid table
  assert_output --partial "error starting plugin non"
  assert_output --partial "no plugin installed matching 'non'"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/invalid_table_test.tpc
}

@test "verify partition with invalid table name format" {
  # Create a test partition configuration with an invalid table name format
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/invalid_format_test.tpc
partition "invalid.table.name" "test_partition" {
  source "chaos_all_columns" {
    row_count = 10
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect invalid.table.name.test_partition --progress=false
  echo $output

  # Verify that the output contains the specific error message about invalid table name format
  assert_output --partial "Invalid name: A name must start with a letter or underscore and may contain only letters, digits, underscores, and dashes"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/invalid_format_test.tpc
}

@test "verify incompatible source type for table" {
  # Create a test partition configuration using an incompatible source type
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/incompatible_source_test.tpc
partition "chaos_date_time" "incompatible_source_test" {
  source "chaos_all_columns" {
    row_count = 10
  }
}
EOF

  # Run tailpipe collect and check for error message
  run tailpipe collect chaos_date_time.incompatible_source_test --progress=false
  echo $output

  # Verify that the output contains the specific error message about incompatible source
  assert_output --partial "source type chaos_all_columns not supported by table chaos_date_time"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/incompatible_source_test.tpc
}

@test "verify collecting a table with no partitions says none are configured" {
  # a custom table with no partition blocks, so it exists but has no partitions
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/no_partitions_format.tpc
format "delimited" "no_partitions_test" {
  delimiter = ","
}
EOF
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/no_partitions_table.tpc
table "no_partitions_test" {
  format = format.delimited.no_partitions_test

  column "tp_timestamp" {
    source = "timestamp"
    type = "timestamp"
  }
}
EOF

  # by table name
  run tailpipe collect no_partitions_test --progress=false
  echo $output
  assert_failure
  assert_output --partial "no partitions are configured for table no_partitions_test"
  refute_output --partial "partition not found"

  # by a partition of the table
  run tailpipe collect no_partitions_test.missing --progress=false
  echo $output
  assert_failure
  assert_output --partial "no partitions are configured for table no_partitions_test"

  # a table which does not exist is still not found
  run tailpipe collect no_such_table_at_all --progress=false
  echo $output
  assert_failure
  assert_output --partial "partition not found: no_such_table_at_all"
  refute_output --partial "no partitions are configured"

  rm -rf $TAILPIPE_INSTALL_DIR/config/no_partitions_format.tpc $TAILPIPE_INSTALL_DIR/config/no_partitions_table.tpc
}

@test "verify behavior when no partitions match pattern" {
  # Create a test partition configuration with a specific name
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/no_match_test.tpc
partition "chaos_all_columns" "specific_partition" {
  source "chaos_all_columns" {
    row_count = 5
  }
}
EOF

  # Run tailpipe collect with a pattern that won't match any partitions
  run tailpipe collect chaos_all_columns.non_matching_* --progress=false
  echo $output

  # Verify that the output contains the correct error message
  assert_output --partial "Error: failed to get partition config: partition not found: chaos_all_columns.non_matching_*"

  # Verify that no data was collected
  # (table output, so the warning is on stdout: the acceptance job sends tailpipe's stderr to its debug log)
  run tailpipe query "select count(*) as count from chaos_all_columns"
  echo $output

  # Should show warning that no data has been collected
  assert_output --partial "Warning: query 1 of 1 failed: no data has been collected for table chaos_all_columns"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/no_match_test.tpc
}

@test "verify multiple matching partitions are collected correctly" {
  # Create multiple test partition configurations
  cat << EOF > $TAILPIPE_INSTALL_DIR/config/wildcard_test.tpc
partition "chaos_all_columns" "wildcard_test_1" {
  source "chaos_all_columns" {
    row_count = 5
  }
}

partition "chaos_all_columns" "wildcard_test_2" {
  source "chaos_all_columns" {
    row_count = 5
  }
}

partition "chaos_all_columns" "wildcard_test_3" {
  source "chaos_all_columns" {
    row_count = 5
  }
}
EOF

  # Run tailpipe collect with wildcard pattern
  run tailpipe collect chaos_all_columns.wildcard_test_* --progress=false
  echo $output

  # Verify that all partitions were collected successfully
  assert_output --partial "Collecting logs for chaos_all_columns.wildcard_test_1"
  assert_output --partial "Collecting logs for chaos_all_columns.wildcard_test_2"
  assert_output --partial "Collecting logs for chaos_all_columns.wildcard_test_3"

  # Verify the total row count across all partitions
  run tailpipe query "select count(*) as count from chaos_all_columns" --output csv
  echo $output

  # Should be 15 rows total (5 rows per partition)
  assert_equal "$output" "count
15"

  # Clean up config file
  rm -rf $TAILPIPE_INSTALL_DIR/config/wildcard_test.tpc
}

function teardown() {
  rm -rf $TAILPIPE_INSTALL_DIR/data
} 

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
