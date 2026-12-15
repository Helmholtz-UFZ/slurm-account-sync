const std = @import("std");
const slurm = @import("slurm");
const Allocator = std.mem.Allocator;

pub fn build(b: *std.Build) !void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });

    const build_zig_zon = b.createModule(.{
        .root_source_file = b.path("build.zig.zon"),
        .target = target,
        .optimize = optimize,
    });

    const exe = b.addExecutable(.{
        .name = "slurm-account-sync",
        .root_module = module,
    });

    try slurm.setupSlurmPath(b, exe);

    const slurm_dep = b.dependency("slurm", .{
        .target = target,
        .optimize = optimize,
        .@"use-slurmfull" = true,
    });

    const cli_dep = b.dependency("cli", .{});

    const yaml_dep = b.dependency("yaml", .{
        .target = target,
        .optimize = optimize,
    });

    exe.root_module.addImport("cli", cli_dep.module("cli"));
    exe.root_module.addImport("yaml", yaml_dep.module("yaml"));
    exe.root_module.addImport("slurm", slurm_dep.module("slurm"));
    exe.root_module.addImport("build.zig.zon", build_zig_zon);

    const exe_unit_tests = b.addTest(.{
        .root_module = module,
    });

    const run_exe_unit_tests = b.addRunArtifact(exe_unit_tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_exe_unit_tests.step);

    b.installArtifact(exe);
}
