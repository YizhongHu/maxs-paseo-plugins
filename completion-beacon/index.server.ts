import type { PluginServerContext, PluginSettingsState } from "@getpaseo/plugin/server";
import { BeaconController } from "./server/beacon-controller.server";
import { createJsonFinishSubscriptionObserver } from "./server/subscription-store.server";
import {
  beaconSettings,
  type BeaconSettingsValues,
  DEFAULT_BEACON_SETTINGS,
} from "./shared/beacon.shared";

export default function contribute(server: PluginServerContext) {
  const settings = server.registerSettings(beaconSettings);
  let currentSettings: BeaconSettingsValues = DEFAULT_BEACON_SETTINGS;
  let receivedUpdate = false;
  let initialSettingsReady: Promise<void> = Promise.resolve();

  const subscriptionObserver = createJsonFinishSubscriptionObserver();
  const controller = new BeaconController({
    getSettings: async () => {
      await initialSettingsReady;
      return currentSettings;
    },
    subscriptionObserver,
  });

  const applySettings = (state: PluginSettingsState<typeof beaconSettings.schema>) => {
    if (state.status === "invalid") {
      console.error(
        `completion-beacon: saved settings are invalid; keeping previous values: ${state.error}`,
      );
      return;
    }
    currentSettings = state.values;
    controller.onSettingsChanged(state.values);
  };

  const stopSettings = settings.subscribe((state) => {
    receivedUpdate = true;
    applySettings(state);
  });

  initialSettingsReady = settings
    .read()
    .then((state) => {
      if (!receivedUpdate) applySettings(state);
    })
    .catch((error: unknown) => {
      console.error("completion-beacon: failed to read initial settings", error);
    });

  void controller.seedSubscriptions();

  const unsubTurnBefore = server.addHook("agent.turn.before", (payload, context) =>
    controller.onTurnBefore(payload, context),
  );
  const unsubTurnAfter = server.addHook("agent.turn.after", (payload, context) =>
    controller.onTurnAfter(payload, context),
  );
  const unsubArchiveAfter = server.addHook("agent.archive.after", (payload) =>
    controller.onArchiveAfter(payload),
  );

  return () => {
    stopSettings();
    unsubTurnBefore();
    unsubTurnAfter();
    unsubArchiveAfter();
    controller.dispose();
  };
}
