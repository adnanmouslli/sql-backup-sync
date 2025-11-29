import { Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { exec } from 'child_process';
import * as path from 'path';
import * as fs from 'fs';
import SFTPClient from 'ssh2-sftp-client';
import { Client } from 'ssh2';

@Injectable()
export class BackupService {
  private readonly logger = new Logger(BackupService.name);

  private LOCAL_DB = process.env.LOCAL_DB || 'hr_arabic';
  private LOCAL_SQL_INSTANCE = process.env.LOCAL_SQL_INSTANCE || 'localhost\\SQLEXPRESS';
  private LOCAL_BACKUP_DIR = process.env.LOCAL_BACKUP_DIR || 'C:\\db_backups';

  private VPS_IP = process.env.VPS_IP!;
  private VPS_USER = process.env.VPS_USER!;
  private VPS_PASSWORD = process.env.VPS_PASSWORD!;
  private VPS_PORT = parseInt(process.env.VPS_PORT || '22');
  private VPS_REMOTE_DIR = process.env.VPS_REMOTE_DIR || '/tmp';
  private VPS_DB = process.env.VPS_DB!;
  private VPS_SQL_USER = process.env.VPS_SQL_USER!;
  private VPS_SQL_PASS = process.env.VPS_SQL_PASS!;
  private VPS_SQL_PORT = process.env.VPS_SQL_PORT || '1433';

  @Cron(CronExpression.EVERY_10_SECONDS)
  async performBackup() {
    this.logger.log('Running SQL Server backup...');

    const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
    const backupName = `${this.LOCAL_DB}-${timestamp}.bak`;
    const backupPath = path.join(this.LOCAL_BACKUP_DIR, backupName);

    try {
      // إنشاء مجلد النسخ الاحتياطية
      if (!fs.existsSync(this.LOCAL_BACKUP_DIR)) {
        fs.mkdirSync(this.LOCAL_BACKUP_DIR, { recursive: true });
      }

      // أخذ نسخة احتياطية
      this.logger.log('Creating SQL Server backup...');
      const backupCommand = `sqlcmd -S "${this.LOCAL_SQL_INSTANCE}" -E -Q "BACKUP DATABASE [${this.LOCAL_DB}] TO DISK='${backupPath}' WITH INIT"`;

      this.logger.debug(`Backup command: ${backupCommand}`);
      await this.execCommand(backupCommand);
      this.logger.log(`✅ Backup created: ${backupPath}`);

      // التحقق من وجود الملف
      if (!fs.existsSync(backupPath)) {
        throw new Error(`Backup file not found: ${backupPath}`);
      }

      const fileSize = fs.statSync(backupPath).size / (1024 * 1024);
      this.logger.log(`Backup file size: ${fileSize.toFixed(2)} MB`);

      // رفع النسخة إلى الـ VPS
      this.logger.log('Uploading backup to VPS...');
      const remotePath = await this.uploadToVPS(backupPath, backupName);
      this.logger.log('✅ Backup uploaded successfully.');

      // استعادة النسخة داخل الـ VPS (من خلال tools container)
      this.logger.log('Executing restore on VPS...');
      await this.restoreOnVPS(remotePath);
      this.logger.log('✅ Restore on VPS completed.');

      // تنظيف النسخ القديمة
      this.cleanupOldBackups();
      this.logger.log('✅ Backup process completed successfully!');
    } catch (error) {
      this.logger.error('❌ Backup failed:', error);
    }
  }

  private execCommand(cmd: string): Promise<void> {
    return new Promise((resolve, reject) => {
      exec(cmd, { timeout: 60000 }, (error, stdout, stderr) => {
        if (error) {
          this.logger.error(`Error: ${stderr || error.message}`);
          reject(error);
        } else {
          if (stdout) this.logger.debug(`Output: ${stdout}`);
          resolve();
        }
      });
    });
  }

  private async uploadToVPS(localPath: string, fileName: string): Promise<string> {
    const sftp = new SFTPClient();

    try {
      this.logger.log(`Connecting to VPS: ${this.VPS_IP}:${this.VPS_PORT}`);

      await sftp.connect({
        host: this.VPS_IP,
        port: this.VPS_PORT,
        username: this.VPS_USER,
        password: this.VPS_PASSWORD,
        readyTimeout: 30000,
      });

      const remotePath = `${this.VPS_REMOTE_DIR}/${fileName}`;
      this.logger.log(`Uploading file: ${fileName}`);

      await sftp.fastPut(localPath, remotePath);

      this.logger.log(`File uploaded to: ${remotePath}`);
      return remotePath;
    } catch (error) {
      this.logger.error(`Upload failed: ${error.message}`);
      throw error;
    } finally {
      await sftp.end();
    }
  }


  private async restoreOnVPS(remotePath: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const ssh = new Client();
      const fileName = path.basename(remotePath);
      // مسار مؤقت آمن داخل حاوية السيكوال سيرفر
      const containerPath = `/var/opt/mssql/backup/${fileName}`; 

      ssh.on('ready', () => {
        this.logger.log('SSH connected to VPS');

        // 1. أمر نسخ الملف من الخادم الرئيسي إلى داخل حاوية قاعدة البيانات
        const copyCommand = `docker cp "${remotePath}" sqlserver-hr:"${containerPath}"`;
        
        // 2. أمر الاستعادة (لاحظ أننا نستخدم المسار الداخلي للحاوية الآن)
        const restoreCommand = `docker exec sqltools-hr /opt/mssql-tools/bin/sqlcmd -S sqlserver-hr -U ${this.VPS_SQL_USER} -P "${this.VPS_SQL_PASS}" -Q "RESTORE DATABASE [${this.VPS_DB}] FROM DISK='${containerPath}' WITH REPLACE, MOVE '${this.LOCAL_DB}' TO '/var/opt/mssql/data/${this.VPS_DB}.mdf', MOVE '${this.LOCAL_DB}_log' TO '/var/opt/mssql/data/${this.VPS_DB}_log.ldf'"`;
        
        // 3. أمر حذف الملف من الخادم ومن الحاوية لتوفير المساحة
        const cleanupCommand = `rm -f "${remotePath}" && docker exec sqlserver-hr rm -f "${containerPath}"`;

        // تجميع الأوامر ليتم تنفيذها بالتسلسل
        const fullCommand = `${copyCommand} && ${restoreCommand} && ${cleanupCommand}`;

        this.logger.debug(`Executing full restore sequence on VPS...`);

        ssh.exec(fullCommand, (err, stream) => {
          if (err) {
            this.logger.error(`SSH exec error: ${err.message}`);
            ssh.end();
            reject(err);
            return;
          }

          let output = '';
          let errorOutput = '';

          stream.on('close', (code, signal) => {
            if (code === 0) {
              this.logger.log('✅ Restore sequence completed successfully');
              ssh.end();
              resolve();
            } else {
              this.logger.error(`Restore failed with output: ${output} \n Error: ${errorOutput}`);
              ssh.end();
              reject(new Error(`Restore failed: ${errorOutput || output}`));
            }
          });

          stream.on('data', (data) => {
            output += data.toString();
            this.logger.debug(`[OUTPUT] ${data.toString()}`);
          });

          stream.stderr.on('data', (data) => {
            errorOutput += data.toString();
            this.logger.warn(`[ERROR] ${data.toString()}`);
          });
        });
      })
      .on('error', (err) => {
        this.logger.error(`SSH connection error: ${err.message}`);
        reject(err);
      })
      .connect({
        host: this.VPS_IP,
        port: this.VPS_PORT,
        username: this.VPS_USER,
        password: this.VPS_PASSWORD,
        readyTimeout: 30000,
      });
    });
  }
  

  private cleanupOldBackups() {
    try {
      if (!fs.existsSync(this.LOCAL_BACKUP_DIR)) return;

      fs.readdirSync(this.LOCAL_BACKUP_DIR).forEach((file) => {
        const fullPath = path.join(this.LOCAL_BACKUP_DIR, file);

        if (!file.endsWith('.bak')) return;

        const ageDays =
          (Date.now() - fs.statSync(fullPath).mtime.getTime()) /
          (1000 * 60 * 60 * 24);

        if (ageDays > 7) {
          fs.unlinkSync(fullPath);
          this.logger.log(`🗑️ Deleted old backup: ${file}`);
        }
      });
    } catch (error) {
      this.logger.error(`Cleanup failed: ${error.message}`);
    }
  }
}