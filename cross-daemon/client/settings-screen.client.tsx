import { type PluginSurfaceProps, type SettingsState, useRpc, useSettings } from "@getpaseo/plugin/client";
import { SettingsAction, SettingsCard, SettingsRow, SettingsSection, SettingsSwitch } from "@getpaseo/plugin/client/ui";
import { useQuery } from "@tanstack/react-query";
import { ScrollView, Text } from "react-native";
import { type CrossDaemonSettings, crossDaemonSettings, discoverTarget, listPeers } from "../shared/cross-daemon.shared";
import type { TargetRegistrationConfig } from "../shared/target-registry.shared";
import { DaemonsSection } from "./daemons-section.client";
import { OwnPasswordRows } from "./own-password-rows.client";
import { PeerAccessSection } from "./peer-access-section.client";
import { PeerPasswordRows } from "./peer-password-rows.client";
import { requestPeerSync } from "./sync-scheduler.client";

const PEERS_KEY = ["cross-daemon", "peers"];
const PEER_NAMES_REFRESH_MS = 5_000;

function describeReach(names: readonly string[] | undefined, failed: boolean): string {
  if (failed) return "Could not read this daemon's peers.";
  if (!names) return "Checking…";
  if (names.length === 0) return "None yet. Switch this on for at least two daemons while the app is open.";
  return names.join(", ");
}

export function CrossDaemonSettingsScreen({ theme, layout }: PluginSurfaceProps) {
  return (
    <ScrollView contentContainerStyle={{ padding: layout.compact ? 0 : 8 }}>
      <ThisDaemonSection theme={theme} />
      <DaemonsSection theme={theme} />
    </ScrollView>
  );
}

function ThisDaemonSection({ theme }: Pick<PluginSurfaceProps, "theme">) {
  const settings = useSettings(crossDaemonSettings);
  const callListPeers = useRpc(listPeers);
  const peers = useQuery({
    queryKey: PEERS_KEY,
    queryFn: () => callListPeers({}),
    refetchInterval: PEER_NAMES_REFRESH_MS,
  });

  if (settings.status === "loading") return <Text style={{ color: theme.colors.foreground }}>Loading settings…</Text>;
  if (settings.status !== "ready") {
    return (
      <SettingsSection title="This daemon">
        <Text accessibilityRole="alert" style={{ color: theme.colors.statusDanger }}>
          {settings.error}
        </Text>
        <SettingsCard>
          <SettingsAction label="Read settings again" actionLabel="Reload" onPress={settings.reload} />
          {settings.status === "invalid" ? (
            <SettingsAction
              label="Replace invalid settings with defaults (switched off, every daemon allowed)"
              actionLabel="Reset"
              disabled={settings.saving}
              onPress={async () => {
                await settings.reset();
              }}
            />
          ) : null}
        </SettingsCard>
      </SettingsSection>
    );
  }

  const save = async (values: CrossDaemonSettings) => {
    if (await settings.save(values, settings.revision)) requestPeerSync();
  };

  return (
    <>
      <SettingsSection title="This daemon">
        <SettingsCard>
          <SettingsSwitch
            label="Allow cross-daemon comms"
            hint="Agents on this daemon can reach agents on other switched-on daemons, and theirs can reach this one, as Per-daemon access allows."
            value={settings.values.enabled}
            disabled={settings.saving}
            error={settings.saveError}
            onValueChange={(enabled) => void save({ ...settings.values, enabled })}
          />
          <SettingsRow
            label="Can reach"
            hint={describeReach(peers.data?.peers.map((peer) => peer.name), peers.isError)}
            error={peers.error?.message ?? null}
          />
          <OwnPasswordRows />
          <PeerPasswordRows peers={peers.data?.peers ?? []} onSaved={() => void peers.refetch()} />
        </SettingsCard>
      </SettingsSection>
      <TargetRegistrationsSection settings={settings} theme={theme} />
      <PeerAccessSection settings={settings} save={save} storedPeers={peers.data?.peers ?? []} />
    </>
  );
}

function TargetRegistrationsSection({ settings, theme }: { settings: Extract<SettingsState<typeof crossDaemonSettings.schema>, { status: "ready" }>; theme: PluginSurfaceProps["theme"] }) {
  const discover = useRpc(discoverTarget);
  const approve = async (target: TargetRegistrationConfig) => {
    const result = await discover({ name: target.name });
    const targets = settings.values.targets.map((candidate) => candidate.name === target.name
      ? { ...candidate, manifest: result.manifest }
      : candidate);
    await settings.save({ ...settings.values, targets }, settings.revision);
  };
  return (
    <SettingsSection
      title="Laptop MCP targets"
      info="Registrations are laptop-local. Discover and approve a manifest before enabling a target; header values are sealed and never sent through the relay."
    >
      {settings.values.targets.length === 0 ? (
        <Text style={{ color: theme.colors.foreground }}>No target registrations configured.</Text>
      ) : settings.values.targets.map((target) => (
        <SettingsCard key={target.name}>
          <SettingsRow
            label={target.name}
            hint={target.manifest ? `Approved manifest ${target.manifest.version}` : "Not approved; discovery is required before enabling"}
          />
          <SettingsAction
            label={target.manifest ? "Rediscover and approve current manifest" : "Discover and approve manifest"}
            actionLabel="Discover"
            disabled={settings.saving}
            onPress={() => void approve(target)}
          />
          <SettingsSwitch
            label="Enable target"
            hint={target.manifest ? "Relay calls may use this registration while enabled." : "Disabled until a manifest is approved."}
            value={target.enabled}
            disabled={settings.saving || target.manifest === null}
            onValueChange={(enabled) => {
              const targets = settings.values.targets.map((candidate) => candidate.name === target.name ? { ...candidate, enabled } : candidate);
              void settings.save({ ...settings.values, targets }, settings.revision);
            }}
          />
        </SettingsCard>
      ))}
    </SettingsSection>
  );
}
