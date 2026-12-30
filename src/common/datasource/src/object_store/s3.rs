// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use object_store::ObjectStore;
pub use object_store::connection::is_supported_in_s3;
use object_store::connection::{
    ACCESS_KEY_ID, DISABLE_EC2_METADATA, ENABLE_VIRTUAL_HOST_STYLE, ENDPOINT, REGION,
    SECRET_ACCESS_KEY, SESSION_TOKEN,
};
use object_store::remote_access::RemoteStorageAccess;
use object_store::services::S3;

use crate::error::{self, Result};
use crate::object_store::{
    connection_value, ensure_server_credentials_allowed, finish_remote_backend,
};

pub fn build_s3_backend(
    host: &str,
    path: &str,
    connection: &HashMap<String, String>,
    remote_storage_access: &RemoteStorageAccess,
) -> Result<ObjectStore> {
    let mut builder = S3::default().root(path).bucket(host);

    if let Some(endpoint) = connection.get(ENDPOINT) {
        builder = builder.endpoint(endpoint);
    }

    if let Some(region) = connection.get(REGION) {
        builder = builder.region(region);
    }

    let session_token = connection_value(connection, SESSION_TOKEN);
    match (
        connection_value(connection, ACCESS_KEY_ID),
        connection_value(connection, SECRET_ACCESS_KEY),
    ) {
        (Some(key_id), Some(key)) => {
            builder = builder.access_key_id(key_id).secret_access_key(key);
            if let Some(session_token) = session_token {
                builder = builder.session_token(session_token);
            }
        }
        (None, None) if session_token.is_none() => {
            ensure_server_credentials_allowed(remote_storage_access, "S3")?;
        }
        _ => {
            return error::InvalidConnectionSnafu {
                msg: format!(
                    "{ACCESS_KEY_ID} and {SECRET_ACCESS_KEY} must be set together, and {SESSION_TOKEN} requires both"
                ),
            }
            .fail();
        }
    }

    if let Some(enable_str) = connection.get(ENABLE_VIRTUAL_HOST_STYLE) {
        let enable = enable_str.as_str().parse::<bool>().map_err(|e| {
            error::InvalidConnectionSnafu {
                msg: format!(
                    "failed to parse the option {}={}, {}",
                    ENABLE_VIRTUAL_HOST_STYLE, enable_str, e
                ),
            }
            .build()
        })?;
        if enable {
            builder = builder.enable_virtual_host_style();
        }
    }

    if let Some(disable_str) = connection.get(DISABLE_EC2_METADATA) {
        let disable = disable_str.as_str().parse::<bool>().map_err(|e| {
            error::InvalidConnectionSnafu {
                msg: format!(
                    "failed to parse the option {}={}, {}",
                    DISABLE_EC2_METADATA, disable_str, e
                ),
            }
            .build()
        })?;
        if disable {
            builder = builder.disable_ec2_metadata();
        }
    }

    finish_remote_backend(builder, remote_storage_access)
}
