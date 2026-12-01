import type { PluginTheme } from "@getpaseo/plugin";
import type { PluginSurfaceProps } from "@getpaseo/plugin/client";
import { Pressable, Text, View } from "react-native";

export function ActionButton({ theme, label, primary = false, disabled = false, onPress }: {
  theme: PluginTheme; label: string; primary?: boolean; disabled?: boolean; onPress: () => void;
}) {
  const { colors } = theme;
  return (
    <Pressable accessibilityRole="button" disabled={disabled} onPress={onPress}
      style={{ borderRadius: 8, paddingHorizontal: 12, paddingVertical: 7, opacity: disabled ? 0.5 : 1,
        backgroundColor: primary ? colors.accent : colors.surface2 }}>
      <Text style={{ color: primary ? colors.accentForeground : colors.foreground, fontSize: 13 }}>{label}</Text>
    </Pressable>
  );
}

// Open is hidden on apps that predate client navigation, as the SDK asks.
export function AgentActions({ theme, agentId, openLabel, navigation }: {
  theme: PluginTheme; agentId: string; openLabel: string; navigation: PluginSurfaceProps["navigation"];
}) {
  return navigation ? <View style={{ flexDirection: "row" }}>
    <ActionButton theme={theme} primary label={openLabel} onPress={() => navigation.openAgent({ agentId })} />
  </View> : null;
}
