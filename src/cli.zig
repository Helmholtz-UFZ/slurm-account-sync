//  slurm-account-sync: Synchronise local users to the Slurm database.
//
//  Copyright (C) 2025 Helmholtz Centre for Environmental Research GmbH - UFZ
//  Written by Toni Harzendorf <toni.harzendorf@ufz.de>
//
//  This program is free software: you can redistribute it and/or modify
//  it under the terms of the GNU General Public License as published by
//  the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.

//  This program is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU General Public License for more details.

//  You should have received a copy of the GNU General Public License
//  along with this program. If not, see <https://www.gnu.org/licenses/>.

const std = @import("std");
const Allocator = std.mem.Allocator;
const cli = @import("cli");
const build_meta = @import("build.zig.zon");
const comptimePrint = std.fmt.comptimePrint;

pub const app_name = "slurm-account-sync";

pub const Arguments = struct {
    send_mail: bool = false,
    dry_run: bool = false,
    debug: bool = false,
    config_path: ?[]const u8 = null,
    cluster: ?[]const u8 = null,
    pub const default: Arguments = .{};
};

pub fn run(arena: Allocator, arg_store: *Arguments, exec: cli.ExecFn) !void {
    var r: cli.AppRunner = try .init(arena);

    const default_options: Arguments = .default;
    const opts: []const cli.Option = &.{
        .{
            .long_name = "send-mail",
            .short_alias = 'm',
            .help = "Send E-Mail notification after sync" ++ comptimePrint("(default: {})", .{default_options.send_mail}),
            .value_ref = r.mkRef(&arg_store.send_mail),
        },
        .{
            .long_name = "dry-run",
            .short_alias = 'd',
            .help = "Only show what would change, but don't commit anything" ++ comptimePrint("(default: {})", .{default_options.dry_run}),
            .value_ref = r.mkRef(&arg_store.dry_run),
        },
        .{
            .long_name = "debug",
            .help = "Enable debug logging" ++ comptimePrint("(default: {})", .{default_options.debug}),
            .value_ref = r.mkRef(&arg_store.debug),
        },
        .{
            .long_name = "config",
            .short_alias = 'c',
            .help = "Path to a custom config file",
            .value_ref = r.mkRef(&arg_store.config_path),
        },
        .{
            .long_name = "cluster",
            .short_alias = 'C',
            .help = "Name of the Slurm Cluster to operate on",
            .value_ref = r.mkRef(&arg_store.cluster),
        },
    };

    const app = cli.App{
        .command = cli.Command{
            .name = app_name,
            .options = try r.allocOptions(opts),
            .target = cli.CommandTarget{
                .action = cli.CommandAction{ .exec = exec },
            },
        },
        .version = build_meta.version,
    };
    return r.run(&app);
}
