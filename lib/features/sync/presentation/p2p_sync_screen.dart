import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:intl/intl.dart';
import 'package:opennutritracker/core/utils/locator.dart';
import 'package:opennutritracker/features/sync/data/p2p_sync_service.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';
import 'package:opennutritracker/features/sync/presentation/pair_device_scanner_screen.dart';
import 'package:qr_flutter/qr_flutter.dart';

/// Settings screen for pure peer-to-peer Iroh QUIC sync between paired devices.
class P2PSyncScreen extends StatefulWidget {
  const P2PSyncScreen({super.key});

  @override
  State<P2PSyncScreen> createState() => _P2PSyncScreenState();
}

class _P2PSyncScreenState extends State<P2PSyncScreen> {
  late final P2PSyncService _syncService;
  bool _creatingInvite = false;
  bool _pairingInProgress = false;

  @override
  void initState() {
    super.initState();
    _syncService = locator<P2PSyncService>();
    _syncService.addListener(_onServiceChanged);
    if (!_syncService.isRunning &&
        _syncService.status != P2PSyncStatus.starting) {
      unawaited(_syncService.start());
    }
  }

  @override
  void dispose() {
    _syncService.removeListener(_onServiceChanged);
    super.dispose();
  }

  void _onServiceChanged() {
    if (mounted) setState(() {});
  }

  Future<void> _generateQr() async {
    setState(() => _creatingInvite = true);
    try {
      await _syncService.createPairingInvite();
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Could not create pairing code: $e')),
      );
    } finally {
      if (mounted) setState(() => _creatingInvite = false);
    }
  }

  Future<void> _scanQrAndPair() async {
    final invite = await Navigator.of(context).push<SyncPairingInvite>(
      MaterialPageRoute<SyncPairingInvite>(
        builder: (_) => const PairDeviceScannerScreen(),
      ),
    );
    if (invite == null || !mounted) return;
    await _redeemInvite(invite);
  }

  Future<void> _pasteCodeAndPair() async {
    final controller = TextEditingController();
    final raw = await showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Enter Pairing Code'),
        content: TextField(
          controller: controller,
          autofocus: true,
          maxLines: 3,
          decoration: const InputDecoration(
            hintText: 'ont-p2p://pair?...',
            border: OutlineInputBorder(),
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.of(ctx).pop(),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.of(ctx).pop(controller.text),
            child: const Text('Pair'),
          ),
        ],
      ),
    );
    controller.dispose();
    if (raw == null || raw.trim().isEmpty || !mounted) return;

    final invite = SyncPairingInvite.tryParse(raw);
    if (invite == null) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Invalid pairing code format.')),
      );
      return;
    }
    await _redeemInvite(invite);
  }

  Future<void> _redeemInvite(SyncPairingInvite invite) async {
    setState(() => _pairingInProgress = true);
    try {
      final peer = await _syncService.pairWithInvite(invite);
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Paired and synced with ${peer.name}.')),
      );
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(
        context,
      ).showSnackBar(SnackBar(content: Text('Pairing failed: $e')));
    } finally {
      if (mounted) setState(() => _pairingInProgress = false);
    }
  }

  Future<void> _renameDevice() async {
    final controller = TextEditingController(text: _syncService.deviceName);
    final next = await showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Device Name'),
        content: TextField(
          controller: controller,
          autofocus: true,
          decoration: const InputDecoration(border: OutlineInputBorder()),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.of(ctx).pop(),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.of(ctx).pop(controller.text),
            child: const Text('Save'),
          ),
        ],
      ),
    );
    controller.dispose();
    if (next != null && next.trim().isNotEmpty) {
      await _syncService.setDeviceName(next);
    }
  }

  Future<void> _confirmUnpair() async {
    final confirmed = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Unpair device?'),
        content: const Text(
          'Your local data will stay intact, but automatic P2P sync with this device will stop until paired again.',
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.of(ctx).pop(false),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.of(ctx).pop(true),
            child: const Text('Unpair'),
          ),
        ],
      ),
    );
    if (confirmed == true) {
      await _syncService.unpair();
    }
  }

  Future<void> _syncNow() async {
    final ok = await _syncService.syncNow();
    if (!mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(
        content: Text(
          ok
              ? 'Synced successfully.'
              : 'Could not reach paired device. Make sure both devices are open and online.',
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);
    final peer = _syncService.pairedPeer;
    final invite = _syncService.activeInvite;
    final status = _syncService.status;

    return Scaffold(
      appBar: AppBar(title: const Text('Device Sync (P2P)')),
      body: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          Card(
            child: Padding(
              padding: const EdgeInsets.all(16),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Row(
                    children: [
                      Icon(
                        Icons.devices_rounded,
                        color: theme.colorScheme.primary,
                      ),
                      const SizedBox(width: 10),
                      Expanded(
                        child: Text(
                          'This Device',
                          style: theme.textTheme.titleMedium,
                        ),
                      ),
                      TextButton.icon(
                        onPressed: _renameDevice,
                        icon: const Icon(Icons.edit_rounded, size: 18),
                        label: const Text('Rename'),
                      ),
                    ],
                  ),
                  const SizedBox(height: 8),
                  Text(
                    _syncService.deviceName,
                    style: theme.textTheme.titleLarge,
                  ),
                  const SizedBox(height: 4),
                  Text(
                    _syncService.myShortId != null
                        ? 'Iroh Node ID: ${_syncService.myShortId}'
                        : 'Starting P2P node…',
                    style: theme.textTheme.bodySmall?.copyWith(
                      color: theme.colorScheme.onSurfaceVariant,
                    ),
                  ),
                  const SizedBox(height: 8),
                  Text(
                    'Direct encrypted peer-to-peer sync over Iroh QUIC. No account, no personal server, and no cloud storage required.',
                    style: theme.textTheme.bodySmall,
                  ),
                ],
              ),
            ),
          ),
          const SizedBox(height: 16),
          if (peer != null)
            Card(
              child: Padding(
                padding: const EdgeInsets.all(16),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Row(
                      children: [
                        Icon(
                          status == P2PSyncStatus.syncing
                              ? Icons.sync_rounded
                              : Icons.link_rounded,
                          color: theme.colorScheme.primary,
                        ),
                        const SizedBox(width: 10),
                        Expanded(
                          child: Text(
                            'Paired with ${peer.name}',
                            style: theme.textTheme.titleMedium,
                          ),
                        ),
                      ],
                    ),
                    const SizedBox(height: 8),
                    Text(
                      'Peer ID: ${peer.endpointId.substring(0, peer.endpointId.length > 16 ? 16 : peer.endpointId.length)}…',
                      style: theme.textTheme.bodySmall?.copyWith(
                        color: theme.colorScheme.onSurfaceVariant,
                      ),
                    ),
                    const SizedBox(height: 4),
                    Text(
                      _syncService.lastSyncedAt != null
                          ? 'Last synced: ${DateFormat.yMMMd().add_Hm().format(_syncService.lastSyncedAt!.toLocal())}'
                          : 'Waiting for first sync…',
                      style: theme.textTheme.bodyMedium,
                    ),
                    if (_syncService.lastError != null &&
                        status == P2PSyncStatus.error) ...[
                      const SizedBox(height: 8),
                      Text(
                        _syncService.lastError!,
                        style: theme.textTheme.bodySmall?.copyWith(
                          color: theme.colorScheme.error,
                        ),
                      ),
                    ],
                    const SizedBox(height: 16),
                    Wrap(
                      spacing: 12,
                      runSpacing: 8,
                      children: [
                        FilledButton.icon(
                          onPressed: status == P2PSyncStatus.syncing
                              ? null
                              : _syncNow,
                          icon: status == P2PSyncStatus.syncing
                              ? const SizedBox(
                                  width: 16,
                                  height: 16,
                                  child: CircularProgressIndicator(
                                    strokeWidth: 2,
                                  ),
                                )
                              : const Icon(Icons.sync_rounded),
                          label: Text(
                            status == P2PSyncStatus.syncing
                                ? 'Syncing…'
                                : 'Sync Now',
                          ),
                        ),
                        OutlinedButton.icon(
                          onPressed: _confirmUnpair,
                          icon: const Icon(Icons.link_off_rounded),
                          label: const Text('Unpair'),
                        ),
                      ],
                    ),
                  ],
                ),
              ),
            )
          else
            Card(
              child: Padding(
                padding: const EdgeInsets.all(16),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      'Pair Your Phone & Mac',
                      style: theme.textTheme.titleMedium,
                    ),
                    const SizedBox(height: 8),
                    const Text(
                      'On one device tap "Show Pairing QR", then scan it (or paste the code) on your other device while both are online.',
                    ),
                    const SizedBox(height: 16),
                    Wrap(
                      spacing: 12,
                      runSpacing: 8,
                      children: [
                        FilledButton.icon(
                          onPressed: _creatingInvite || _pairingInProgress
                              ? null
                              : _generateQr,
                          icon: const Icon(Icons.qr_code_2_rounded),
                          label: Text(
                            _creatingInvite ? 'Preparing…' : 'Show Pairing QR',
                          ),
                        ),
                        OutlinedButton.icon(
                          onPressed: _pairingInProgress ? null : _scanQrAndPair,
                          icon: const Icon(Icons.qr_code_scanner_rounded),
                          label: const Text('Scan QR'),
                        ),
                        OutlinedButton.icon(
                          onPressed: _pairingInProgress
                              ? null
                              : _pasteCodeAndPair,
                          icon: const Icon(Icons.paste_rounded),
                          label: const Text('Paste Code'),
                        ),
                      ],
                    ),
                    if (_pairingInProgress) ...[
                      const SizedBox(height: 16),
                      const LinearProgressIndicator(),
                      const SizedBox(height: 8),
                      const Text('Connecting peer-to-peer and syncing…'),
                    ],
                  ],
                ),
              ),
            ),
          if (invite != null) ...[
            const SizedBox(height: 16),
            Card(
              child: Padding(
                padding: const EdgeInsets.all(20),
                child: Column(
                  children: [
                    Text(
                      'Scan from your other device',
                      style: theme.textTheme.titleMedium,
                    ),
                    const SizedBox(height: 16),
                    Container(
                      padding: const EdgeInsets.all(12),
                      decoration: BoxDecoration(
                        color: Colors.white,
                        borderRadius: BorderRadius.circular(16),
                      ),
                      child: QrImageView(
                        data: invite.toUriString(),
                        size: 220,
                        backgroundColor: Colors.white,
                      ),
                    ),
                    const SizedBox(height: 12),
                    Text(
                      'One-time code valid for 5 minutes. Keep this screen open until pairing finishes.',
                      textAlign: TextAlign.center,
                      style: theme.textTheme.bodySmall,
                    ),
                    const SizedBox(height: 12),
                    Wrap(
                      spacing: 12,
                      children: [
                        OutlinedButton.icon(
                          onPressed: () {
                            Clipboard.setData(
                              ClipboardData(text: invite.toUriString()),
                            );
                            ScaffoldMessenger.of(context).showSnackBar(
                              const SnackBar(
                                content: Text('Pairing code copied.'),
                              ),
                            );
                          },
                          icon: const Icon(Icons.copy_rounded),
                          label: const Text('Copy Code'),
                        ),
                        TextButton(
                          onPressed: _syncService.cancelPairingInvite,
                          child: const Text('Cancel'),
                        ),
                      ],
                    ),
                  ],
                ),
              ),
            ),
          ],
        ],
      ),
    );
  }
}
