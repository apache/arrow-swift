// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import XCTest
@testable import Arrow

/// Regression tests that feed malformed inputs collected by OSS-Fuzz into
/// `ArrowReader`. The inputs are read from the `apache/arrow-testing` submodule
/// (see `.gitmodules`), located via the `ARROW_TEST_DATA` environment variable,
/// following the same convention as the other Arrow implementations.
///
/// A failing test here means the reader crashed (trap, out-of-bounds access,
/// force unwrap, ...) instead of returning a `.failure` result. Either a
/// successful read or a graceful `.failure(ArrowError)` is acceptable.
final class FuzzRegressionTests: XCTestCase {
    private func fuzzFiles(in subdirectory: String) throws -> [URL] {
        guard let dataDir = ProcessInfo.processInfo.environment["ARROW_TEST_DATA"] else {
            throw XCTSkip("ARROW_TEST_DATA is not set")
        }
        let directory = URL(fileURLWithPath: dataDir)
            .appendingPathComponent(subdirectory, isDirectory: true)
        let files = try FileManager.default.contentsOfDirectory(
            at: directory,
            includingPropertiesForKeys: nil,
            options: [.skipsHiddenFiles])
        return files
            .filter { $0.lastPathComponent != "README.md" }
            .sorted { $0.lastPathComponent < $1.lastPathComponent }
    }

    func testFromFileDoesNotCrashOnFuzzCorpus() throws {
        let files = try fuzzFiles(in: "arrow-ipc-file")
        XCTAssertFalse(files.isEmpty, "No arrow-ipc-file fuzz inputs found")
        for file in files {
            print("fuzz fromFile: \(file.lastPathComponent)")
            _ = ArrowReader().fromFile(file)
        }
    }

    func testReadStreamingDoesNotCrashOnFuzzCorpus() throws {
        let files = try fuzzFiles(in: "arrow-ipc-stream")
        XCTAssertFalse(files.isEmpty, "No arrow-ipc-stream fuzz inputs found")
        for file in files {
            print("fuzz readStreaming: \(file.lastPathComponent)")
            let data = try Data(contentsOf: file)
            _ = ArrowReader().readStreaming(data)
        }
    }
}
