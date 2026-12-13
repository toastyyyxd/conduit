const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{ .default_target = .{ .cpu_model = .baseline } });
    const optimize = b.standardOptimizeOption(.{});

    // The library module consumed by dependants as `@import("conduit")`.
    const conduit = b.addModule("conduit", .{
        .root_source_file = b.path("src/conduit.zig"),
    });

    // --- Tests -------------------------------------------------------------
    const test_mod = b.createModule(.{
        .root_source_file = b.path("test/tests.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    test_mod.addImport("conduit", conduit);
    const tests = b.addTest(.{
        .name = "conduit_tests",
        .root_module = test_mod,
        .use_llvm = true,
    });
    const install_tests = b.addInstallArtifact(tests, .{});
    const test_build_step = b.step("test-build", "Build unit, concurrency and ordering tests");
    test_build_step.dependOn(&install_tests.step);
    const run_tests = b.addRunArtifact(tests);
    // The binary is always host-native here; Zig's foreign check misreads the
    // sandbox dynamic linker when this runs inside a Nix build.
    run_tests.skip_foreign_checks = true;
    const test_step = b.step("test", "Run unit, concurrency and ordering tests");
    test_step.dependOn(&run_tests.step);

    // --- Stress ------------------------------------------------------------
    // Each configuration validates exactly-once delivery, per-producer order and
    // drain invariants for `duration_s` seconds. CI runs one configuration per
    // matrix job for an hour.
    const stress_config = b.option([]const u8, "config", "Stress configuration name, or `all`") orelse "all";
    const stress_duration = b.option(u32, "duration_s", "Seconds to run each configuration") orelse 2;
    const stress_opts = b.addOptions();
    stress_opts.addOption([]const u8, "config", stress_config);
    stress_opts.addOption(u32, "duration_s", stress_duration);

    const stress_mod = b.createModule(.{
        .root_source_file = b.path("stress/stress.zig"),
        .target = target,
        .optimize = .ReleaseFast,
        .link_libc = true,
    });
    stress_mod.addImport("conduit", conduit);
    stress_mod.addOptions("build_options", stress_opts);
    const stress_exe = b.addExecutable(.{
        .name = "conduit_stress",
        .root_module = stress_mod,
        .use_llvm = true,
    });
    const install_stress = b.addInstallArtifact(stress_exe, .{});
    const stress_build_step = b.step("stress-build", "Build long-running stress validation");
    stress_build_step.dependOn(&install_stress.step);
    const run_stress = b.addRunArtifact(stress_exe);
    const stress_step = b.step("stress", "Run long-running stress validation");
    stress_step.dependOn(&run_stress.step);

    // --- Benchmark ---------------------------------------------------------
    const bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/bench.zig"),
        .target = target,
        .optimize = .ReleaseFast,
        .link_libc = true,
    });
    bench_mod.addImport("conduit", conduit);
    const bench_exe = b.addExecutable(.{
        .name = "conduit_bench",
        .root_module = bench_mod,
        .use_llvm = true,
    });
    const install_bench = b.addInstallArtifact(bench_exe, .{});
    const bench_build_step = b.step("bench-build", "Build the benchmark");
    bench_build_step.dependOn(&install_bench.step);
    const run_bench = b.addRunArtifact(bench_exe);
    const bench_step = b.step("bench", "Benchmark Conduit");
    bench_step.dependOn(&run_bench.step);
}
