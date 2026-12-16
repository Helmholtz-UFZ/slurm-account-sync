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
const slurm = @import("slurm");
const passwd = @import("passwd.zig");
const Runtime = @import("main.zig").Runtime;
const log = std.log.scoped(.sync);
const Connection = slurm.db.Connection;
const SlurmList = slurm.db.List;
const Account = slurm.db.Account;
const Association = slurm.db.Association;
const User = slurm.db.User;
const NoValue = slurm.common.NoValue;
const uid_t = std.posix.uid_t;

var rt: *Runtime = undefined;
const nobody: uid_t = 65534;

pub fn run(runtime_data: *Runtime) void {
    rt = runtime_data;

    createOrganizations();
    addOrModifyUsers();
    deleteOldUsers();
    deleteEmptyAccounts();
}

fn loadAssociations() ?*SlurmList(*Association) {
    const assocs = slurm.db.association.load(rt.db_conn, .{}) catch |err| {
        log.err("Failed to load Associations. Cannot continue cleanup of old Associations", .{});
        log.err("The error was: {s}", .{@errorName(err)});
        return null;
    };
    return assocs;
}

fn findSlurmUser(local_name: [:0]const u8) ?*User {
    for (rt.slurm_users) |slurm_user| {
        if (slurm.parseCStrZ(slurm_user.name)) |slurm_name| {
            if (std.mem.eql(u8, slurm_name, local_name)) return slurm_user;
        }
    }
    return null;
}

fn findLocalUser(slurm_name: [:0]const u8) ?*passwd.User {
    for (rt.local_users.items) |*local_user| {
        if (std.mem.eql(u8, slurm_name, local_user.name)) return local_user;
    }
    return null;
}

fn findAccount(name: []const u8) ?*Account {
    for (rt.slurm_accounts) |account| {
        if (slurm.parseCStrZ(account.name)) |account_name| {
            if (std.mem.eql(u8, account_name, name)) return account;
        }
    }
    return null;
}

fn isAccountAlreadyAdded(name: []const u8) bool {
    for (rt.accounts_added.items) |account| {
        if (std.mem.eql(u8, name, account)) return true;
    }

    if (findAccount(name)) |_| return true;
    return false;
}

fn accountInUse(account_name: [:0]const u8, assocs: *SlurmList(*Association)) bool {
    var assoc_iter = assocs.iter();
    defer assoc_iter.deinit();

    while (assoc_iter.next()) |assoc| {
        if (slurm.parseCStrZ(assoc.acct)) |assoc_account| {
            if (assoc.user == null) continue;
            if (std.mem.eql(u8, assoc_account, account_name)) return true;
        }

        if (slurm.parseCStrZ(assoc.parent_acct)) |assoc_parent| {
            if (std.mem.eql(u8, assoc_parent, account_name)) return true;
        }
    }
    return false;
}

fn commitChange() void {
    // No need to call db_conn.rollback() - we just don't need to commit
    // anything
    if (rt.args.dry_run) return;
    rt.db_conn.commit() catch {
        log.err("Failed to commit changes to slurmdbd", .{});
    };
}

fn createOrganizations() void {
    log.info("Making sure Organization accounts exist...", .{});
    for (rt.config.organizations) |org| {
        if (findAccount(org) != null) continue;
        addAccount(rt.allocator.dupeZ(u8, org) catch @panic("OOM"), "root");
    }
}

fn addOrModifyUsers() void {
    log.info("Adding new Associations...", .{});
    for (rt.local_users.items) |*local_user| {
        if (local_user.uid < rt.config.uid_range.min or
            local_user.uid >= rt.config.uid_range.max or
            local_user.uid == nobody)
            continue;

        if (findSlurmUser(local_user.name)) |slurm_user| {
            modifyUser(local_user, slurm_user);
        } else {
            addUser(local_user);
        }
    }
}

fn modifyUser(local_user: *passwd.User, slurm_user: *User) void {
    // User exists, check for changes
    const def_acct = slurm.parseCStrZ(slurm_user.default_acct);
    if (def_acct == null) return;

    if (!std.mem.eql(u8, local_user.account, def_acct.?)) {
        // department doesn't match, add new assoc
        addAccount(local_user.account, local_user.parent_account);
        addUserAssociation(local_user);
    }
}

fn deleteEmptyAccounts() void {
    const assocs = loadAssociations() orelse return;

    log.info("Deleting empty accounts...", .{});
    skipOrgDeletion: for (rt.slurm_accounts) |account| {
        const name = slurm.parseCStrZ(account.name);
        if (name == null) {
            log.warn("Encountered Slurm Account with null name, skipping.", .{});
            continue;
        }

        for (rt.config.organizations) |org| {
            if (std.mem.eql(u8, org, name.?)) continue :skipOrgDeletion;
        }

        if (!accountInUse(name.?, assocs) or account.assoc_list == null) {
            deleteAccount(name.?);
        }
    }
}

fn deleteOldUsers() void {
    deleteOldUserAssociations();

    log.info("Deleting non existent Users...", .{});
    skipDeletion: for (rt.slurm_users) |u| {
        const slurm_name = slurm.parseCStrZ(u.name);
        if (slurm_name == null) {
            log.warn("Encountered Slurm user with null name, skipping.", .{});
            continue;
        }

        for (rt.config.ignore_users_on_delete) |ignore_user| {
            if (std.mem.eql(u8, ignore_user, slurm_name.?)) continue :skipDeletion;
        }

        const local_user = findLocalUser(slurm_name.?);
        if (local_user == null) deleteUser(slurm_name.?);
    }
}

fn deleteOldUserAssociations() void {
    var assocs = loadAssociations() orelse return;
    var assoc_iter = assocs.iter();

    log.info("Deleting unused Associations...", .{});
    while (assoc_iter.next()) |assoc| {
        const account = slurm.parseCStrZ(assoc.acct);
        const user = slurm.parseCStrZ(assoc.user);

        if (account == null or user == null) continue;
        if (assoc.is_def != NoValue.u16 and assoc.is_def > 0) continue;

        const filter: Association.Filter = .{
            .acct_list = slurm.db.list.fromCStr(&[_][:0]const u8{
                account.?,
            }),
            .user_list = slurm.db.list.fromCStr(&[_][:0]const u8{
                user.?,
            }),
        };

        const assoc_fmt = "User={?s} Account={?s}";
        const print_args = .{
            user,
            account,
        };

        _ = slurm.db.association.remove(rt.db_conn, filter) catch |err| {
            const err_entry = slurm.err.toEntry(err);
            switch (err) {
                error.JobsRunningOnAssoc => {
                    log.err(" " ++ assoc_fmt ++ " still has jobs running, trying again later...", print_args);
                    // TODO: Might need a rollback here, because the slurmdbd
                    // will happily delete it anyway if the client happens to
                    // commit.
                    continue;
                },
                else => {
                    log.err("Failed to delete Association: " ++ assoc_fmt, print_args);
                    log.err("The error was: {s}", .{err_entry.description});
                    continue;
                },
            }
        };

        log.info("  " ++ assoc_fmt, print_args);
        commitChange();
        rt.change_attempted = true;
    }
}

fn addAccount(name: [:0]const u8, parent: [:0]const u8) void {
    if (isAccountAlreadyAdded(name)) return;

    var acct_list: *SlurmList(*Account) = .initNoDestroyItems();
    defer acct_list.deinit();

    var account: Account = .{
        .name = name,
        .organization = parent,
        .description = name,
    };
    acct_list.append(&account);
    slurm.db.account.add(rt.db_conn, acct_list) catch {
        log.err("Failed to add Account: {s}", .{name});
        return;
    };

    rt.accounts_added.append(rt.allocator, name) catch @panic("OOM");

    var assoc: Association = .{
        .acct = name,
        .parent_acct = parent,
    };
    addAssociation(&assoc);
}

fn deleteAccount(account: [:0]const u8) void {
    var assoc_filter: Association.Filter = .{
        .acct_list = slurm.db.list.fromCStr(&[_][:0]const u8{account}),
    };

    var filter: Account.Filter = .{
        .assoc_cond = &assoc_filter,
    };

    _ = slurm.db.account.remove(rt.db_conn, &filter) catch |err| {
        const err_entry = slurm.err.toEntry(err);
        log.err("Cannot delete Account: {s}", .{account});
        log.err("The error was: ", .{});
        log.err("{s}({d}): {s}", .{
            err_entry.name,
            err_entry.code,
            err_entry.description,
        });
        return;
    };

    log.info("  {s}", .{account});
    commitChange();
    rt.change_attempted = true;
}

fn parseTresList(list: ?[]const []const u8) ?[*:0]const u8 {
    if (list == null) return null;

    var str: std.ArrayListUnmanaged(u8) = .empty;

    for (list.?) |item| {
        var it = std.mem.splitScalar(u8, item, '=');
        const spec = it.first();
        const value = it.rest();

        var id: ?u32 = null;
        for (rt.tres) |tres| {
            const tres_type = slurm.parseCStrZ(tres.type);
            if (tres_type == null or tres.id <= 0) continue;

            const tres_name = slurm.parseCStrZ(tres.name);
            const tres_full = if (tres_name) |name|
                std.fmt.allocPrint(
                    rt.allocator,
                    "{s}/{s}",
                    .{ tres_type.?, name },
                ) catch return null
            else
                tres_type.?;

            if (std.mem.eql(u8, tres_full, spec)) {
                id = tres.id;
                break;
            }
        }

        if (id == null) {
            log.warn(
                "TRES {s} does not seem to exist on this Cluster, ignoring...",
                .{spec},
            );
            continue;
        }

        const sep = if (str.items.len > 0) "," else "";
        const item_formatted = std.fmt.allocPrint(
            rt.allocator,
            "{s}{d}={s}",
            .{ sep, id.?, value },
        ) catch return null;
        str.appendSlice(rt.allocator, item_formatted) catch return null;
    }

    if (str.items.len == 0) return null;

    const slice = str.toOwnedSliceSentinel(rt.allocator, 0) catch return null;
    return slice.ptr;
}

fn addAssociation(assoc: *Association) void {
    var assoc_list: *SlurmList(*Association) = .initNoDestroyItems();
    defer assoc_list.deinit();

    const is_user_assoc = assoc.user != null;

    assoc.cluster = rt.cluster;

    if (rt.config.limits) |limits| {
        if (is_user_assoc) {
            assoc.is_def = 1;
            assoc.shares_raw = limits.shares orelse NoValue.u32;
            assoc.max_submit_jobs = limits.max_submit_jobs orelse NoValue.u32;
            assoc.grp_submit_jobs = limits.grp_submit_jobs orelse NoValue.u32;
            assoc.grp_tres_run_mins = parseTresList(limits.grp_tres_run_mins);
            assoc.grp_tres_mins = parseTresList(limits.grp_tres_mins);
            assoc.grp_tres = parseTresList(limits.grp_tres);
            assoc.max_tres_pj = parseTresList(limits.max_tres_per_job);
            assoc.max_tres_pn = parseTresList(limits.max_tres_per_node);
            assoc.max_tres_mins_pj = parseTresList(limits.max_tres_mins_per_job);
            assoc.max_tres_run_mins = parseTresList(limits.max_tres_run_mins);
            assoc.grp_jobs = limits.grp_jobs orelse NoValue.u32;
            assoc.max_jobs = limits.max_jobs orelse NoValue.u32;
            assoc.max_jobs_accrue = limits.max_jobs_accrue orelse NoValue.u32;
            assoc.grp_jobs_accrue = limits.grp_jobs_accrue orelse NoValue.u32;

            //          log.debug(
            //              "  GrpTRESRunMins raw value: {?s} ({s})",
            //              .{ assoc.grp_tres_run_mins, limits.grp_tres_run_mins },
            //          );
            //          log.debug(
            //              "  GrpTRES raw value: {?s} ({s})",
            //              .{ assoc.grp_tres, limits.grp_tres },
            //          );
        }
    }

    assoc_list.append(assoc);

    const assoc_fmt = "User={?s} Account={?s} ({?s})";
    const print_args = .{
        if (is_user_assoc) assoc.user else "N/A",
        assoc.acct,
        assoc.parent_acct,
    };

    slurm.db.association.add(rt.db_conn, assoc_list) catch {
        log.err("Failed to add Association" ++ assoc_fmt, print_args);
        return;
    };
    log.info("  " ++ assoc_fmt, print_args);

    commitChange();
    rt.change_attempted = true;
}

fn addUser(user: *passwd.User) void {
    addAccount(user.account, user.parent_account);

    var user_list: *SlurmList(*User) = .initNoDestroyItems();
    defer user_list.deinit();

    var slurm_user: User = .{
        .name = user.name,
        .default_acct = user.account,
    };

    user_list.append(&slurm_user);
    slurm.db.user.add(rt.db_conn, user_list) catch {
        log.err("slurm.db.user.add() failed for User {s}", .{user.name});
        return;
    };
    addUserAssociation(user);
}

fn deleteUser(user: [:0]const u8) void {
    var assoc_filter: Association.Filter = .{
        .user_list = slurm.db.list.fromCStr(&[_][:0]const u8{user}),
    };

    const filter: User.Filter = .{ .assoc_cond = &assoc_filter };

    _ = slurm.db.user.remove(rt.db_conn, filter) catch |err| {
        const err_entry = slurm.err.toEntry(err);
        log.err("Cannot delete User: {s}", .{user});
        log.err("The error was: ", .{});
        log.err("{s}({d}): {s}", .{
            err_entry.name,
            err_entry.code,
            err_entry.description,
        });
        return;
    };

    log.info("  {s}", .{user});
    commitChange();
    rt.change_attempted = true;
}

fn addUserAssociation(user: *passwd.User) void {
    var assoc: Association = .{
        .user = user.name,
        .acct = user.account,
        .parent_acct = user.parent_account,
    };
    addAssociation(&assoc);
}
