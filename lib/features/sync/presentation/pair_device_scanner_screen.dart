import 'package:flutter/material.dart';
import 'package:mobile_scanner/mobile_scanner.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';

/// Camera QR scanner for redeeming a P2P pairing invite (`ont-p2p://pair?...`).
class PairDeviceScannerScreen extends StatefulWidget {
  const PairDeviceScannerScreen({super.key});

  @override
  State<PairDeviceScannerScreen> createState() =>
      _PairDeviceScannerScreenState();
}

class _PairDeviceScannerScreenState extends State<PairDeviceScannerScreen> {
  final _controller = MobileScannerController(
    formats: const [BarcodeFormat.qrCode],
  );
  bool _handled = false;

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  void _onDetect(BarcodeCapture capture) {
    if (_handled) return;
    for (final barcode in capture.barcodes) {
      final raw = barcode.rawValue;
      if (raw == null) continue;
      final invite = SyncPairingInvite.tryParse(raw);
      if (invite != null) {
        _handled = true;
        Navigator.of(context).pop(invite);
        return;
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('Scan Pairing QR Code')),
      body: Stack(
        fit: StackFit.expand,
        children: [
          MobileScanner(controller: _controller, onDetect: _onDetect),
          Align(
            alignment: Alignment.bottomCenter,
            child: SafeArea(
              child: Container(
                margin: const EdgeInsets.all(20),
                padding: const EdgeInsets.symmetric(
                  horizontal: 16,
                  vertical: 12,
                ),
                decoration: BoxDecoration(
                  color: Colors.black.withValues(alpha: 0.72),
                  borderRadius: BorderRadius.circular(14),
                ),
                child: const Text(
                  'Point your camera at the pairing QR code shown on your other device.',
                  textAlign: TextAlign.center,
                  style: TextStyle(color: Colors.white),
                ),
              ),
            ),
          ),
        ],
      ),
    );
  }
}
