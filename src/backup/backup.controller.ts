import { Controller, Get, Param, Delete, Logger } from '@nestjs/common';
import * as fs from 'fs';
import * as path from 'path';
import { BackupService } from './backup.service';

@Controller('backup')
export class BackupController {
  private readonly logger = new Logger(BackupController.name);

  constructor(private readonly backupService: BackupService) {}

  // تشغيل النسخة الاحتياطية يدويًا
  @Get('run')
  async runBackup() {
    console.log("test")
    this.logger.log('Manual backup requested...');
    await this.backupService.performBackup();
    return { message: 'Backup started manually.' };
  }

  // عرض النسخ الاحتياطية الموجودة في المسار المحلي
  @Get('list')
  getLocalBackups() {
    const dir = process.env.LOCAL_BACKUP_DIR;

    if (!dir || !fs.existsSync(dir)) {
      return { backups: [] };
    }

    const backups = fs
      .readdirSync(dir)
      .filter((f) => f.endsWith('.bak'))
      .map((file) => ({
        file,
        fullPath: path.join(dir, file),
        sizeMB: (fs.statSync(path.join(dir, file)).size / (1024 * 1024)).toFixed(2),
        modified: fs.statSync(path.join(dir, file)).mtime,
      }));

    return { backups };
  }

  // حذف نسخة احتياطية محددة
  @Delete(':file')
  deleteBackup(@Param('file') file: string) {
    const dir = process.env.LOCAL_BACKUP_DIR;
    const fullPath = path.join(dir!, file);

    if (fs.existsSync(fullPath)) {
      fs.unlinkSync(fullPath);
      return { message: `Backup ${file} deleted.` };
    }

    return { message: `Backup ${file} not found.` };
  }

  // اختبار السيرفر
  @Get('ping')
  ping() {
    return { message: 'Backup service is running.' };
  }
}
